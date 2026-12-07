package application

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/shun159/molecule/actor"
	"github.com/shun159/molecule/behaviours/supervisor"
	"github.com/shun159/molecule/proc"
)

// App is an application: a tree of processes started and stopped as a
// whole, from its top, usually a supervisor.
type App struct {
	Name  string
	Start supervisor.Starter
	// Restart is what the end of its top does: a Permanent application
	// takes the others down with it, a Temporary one is only reported.
	Restart Restart
	// Shutdown is how long its top is given to stop, before it is killed;
	// zero waits however long it takes, as a supervisor stopping its
	// children in turn may need.
	Shutdown time.Duration
}

// Restart is the type of an application, as in OTP.
type Restart int

const (
	// Permanent: when its top ends, all the applications stop.
	Permanent Restart = iota
	// Temporary: when its top ends, it is reported, and the others run on.
	Temporary
)

// Running are applications started.
type Running struct {
	n *proc.Node

	mu      sync.Mutex
	apps    []*running
	stopped bool // no more are started

	once   sync.Once
	done   chan struct{}
	reason error
}

type running struct {
	app    App
	master proc.PID
	top    proc.PID
}

// Messages to the master of an application.
type (
	stopApp struct{}
	// killTop kills the top that would not stop in time.
	killTop struct{}
)

// Start starts apps, in order, on the node of the program or the one
// actor.OnNode gives, and returns once they all have started. If one fails
// to start, those already started are stopped, in reverse order, and the
// error returned.
func Start(ctx context.Context, apps []App, opts ...actor.Option) (*Running, error) {
	r := &Running{n: actor.StartOptionsOf(opts).OnNode(), done: make(chan struct{})}
	if err := r.Start(ctx, apps...); err != nil {
		r.stopAll(context.Background())
		return nil, err
	}
	return r, nil
}

// ErrStopped is returned by Running.Start once the applications are
// stopped, or have ended.
var ErrStopped = errors.New("application: stopped")

// Start starts more applications, in order, after those running: they
// stop before them, in reverse order, as if they had been started with
// them. It is for a program that can start some only once others run and
// it has done work of its own in between. If one fails to start, those
// this call started are stopped, in reverse order, and the error returned;
// those started before run on.
func (r *Running) Start(ctx context.Context, apps ...App) error {
	var started []*running
	for _, app := range apps {
		r.mu.Lock()
		closed := r.closed()
		r.mu.Unlock()
		var a *running
		err := ErrStopped
		if !closed {
			a, err = r.start(ctx, app)
		}
		if err == nil {
			// Checked again: the applications may have stopped meanwhile.
			r.mu.Lock()
			if r.closed() {
				err = ErrStopped
			} else {
				r.apps = append(r.apps, a)
			}
			r.mu.Unlock()
			if err != nil {
				stopApps(context.Background(), r.n, []*running{a})
			}
		}
		if err != nil {
			r.mu.Lock()
			r.apps = slices.DeleteFunc(r.apps, func(a *running) bool { return slices.Contains(started, a) })
			r.mu.Unlock()
			stopApps(context.Background(), r.n, started)
			return fmt.Errorf("application %s: %w", app.Name, err)
		}
		started = append(started, a)
	}
	return nil
}

// start starts the master of app, which starts its top, linked to it.
func (r *Running) start(ctx context.Context, app App) (*running, error) {
	a := &running{app: app}
	tops := make(chan proc.PID, 1)
	pid, err := r.n.Start(ctx, func(self *proc.Self) error {
		self.TrapExit(true)
		top, err := app.Start.StartLink(ctx, self)
		if err != nil {
			self.InitAck(err)
			return nil
		}
		tops <- top
		self.SetLabel("application master " + app.Name)
		self.InitAck(nil)
		return r.master(self, a, top)
	})
	if err != nil {
		return nil, err
	}
	a.master, a.top = pid, <-tops
	return a, nil
}

// master watches the top of an application until it ends, or stops it
// when asked.
func (r *Running) master(self *proc.Self, a *running, top proc.PID) error {
	var stoppers []actor.From
	for {
		msg, err := self.Receive(context.Background())
		if err != nil {
			return err
		}
		switch m := msg.(type) {
		case proc.ExitMsg:
			if m.From == top {
				r.topEnded(self, a, m.Reason, stoppers)
				return nil
			}
		case actor.CallMsg:
			if _, ok := m.Req.(stopApp); ok {
				stoppers = stopTop(self, a, top, stoppers, m.From)
			}
		case killTop:
			self.Exit(top, proc.Kill)
		}
	}
}

// topEnded is the end of the top of a: the callers that stopped it, if
// any, are replied to; or else it ended by itself.
func (r *Running) topEnded(self *proc.Self, a *running, reason error, stoppers []actor.From) {
	if stoppers == nil {
		r.ended(a, reason)
		return
	}
	for _, from := range stoppers {
		actor.SendReply(self, from, nil)
	}
}

// stopTop stops the top of a for the caller from: at the first caller, a
// shutdown, and a kill once the shutdown time of a is over, if it has
// one. It returns the callers to reply to when the top has ended.
func stopTop(self *proc.Self, a *running, top proc.PID, stoppers []actor.From, from actor.From) []actor.From {
	if stoppers == nil {
		self.Exit(top, proc.Shutdown)
		if d := a.app.Shutdown; d > 0 {
			n, pid := self.Node(), self.PID()
			time.AfterFunc(d, func() { n.Send(pid, killTop{}) })
		}
	}
	return append(stoppers, from)
}

// ended handles the end of the top of a, not stopped.
func (r *Running) ended(a *running, reason error) {
	level := slog.LevelInfo
	if proc.IsAbnormal(reason) {
		level = slog.LevelError
	}
	kind := "permanent"
	if a.app.Restart == Temporary {
		kind = "temporary"
	}
	r.n.Logger().Log(context.Background(), level, "application exited",
		slog.String("application", a.app.Name), slog.String("reason", reason.Error()), slog.String("type", kind))
	if a.app.Restart == Permanent {
		r.finish(fmt.Errorf("application %s exited: %w", a.app.Name, reason))
	}
}

func (r *Running) finish(reason error) {
	r.once.Do(func() {
		r.reason = reason
		close(r.done)
	})
}

// Done is closed when a permanent application has ended, or the
// applications are stopped.
func (r *Running) Done() <-chan struct{} { return r.done }

// Err returns why the applications ended: the end of a permanent one, or
// nil once stopped.
func (r *Running) Err() error {
	select {
	case <-r.done:
		return r.reason
	default:
		return nil
	}
}

// Apps returns the names of the applications, in the order they started.
func (r *Running) Apps() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var names []string
	for _, a := range r.apps {
		names = append(names, a.app.Name)
	}
	return names
}

// Top returns the top process of the application name.
func (r *Running) Top(name string) (proc.PID, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, a := range r.apps {
		if a.app.Name == name {
			return a.top, true
		}
	}
	return proc.PID{}, false
}

// Stop stops the applications, in reverse order, each once its top has
// stopped, and returns once they all have, or ctx is done.
func (r *Running) Stop(ctx context.Context) error {
	r.finish(nil)
	return r.stopAll(ctx)
}

func (r *Running) stopAll(ctx context.Context) error {
	r.mu.Lock()
	r.stopped = true
	apps := slices.Clone(r.apps)
	r.mu.Unlock()
	return stopApps(ctx, r.n, apps)
}

// closed reports whether no more applications are to start: they are
// stopped, or one permanent has ended. Called with mu held.
func (r *Running) closed() bool {
	select {
	case <-r.done:
		return true
	default:
		return r.stopped
	}
}

// stopApps stops apps, in reverse order.
func stopApps(ctx context.Context, n *proc.Node, apps []*running) error {
	var errs []error
	for i := len(apps) - 1; i >= 0; i-- {
		a := apps[i]
		_, err := actor.Call(ctx, n, a.master, stopApp{})
		var exit *actor.ExitError
		if err != nil && !errors.As(err, &exit) { // a master gone has nothing to stop
			errs = append(errs, fmt.Errorf("application %s: %w", a.app.Name, err))
		}
	}
	return errors.Join(errs...)
}

// Run starts apps, as Start does, and runs them until ctx is done, the
// program gets SIGINT or SIGTERM, or a permanent application ends; then
// it stops them, in reverse order, and returns: nil, or the end of the
// permanent application. It is what main does.
//
// Done while the applications start, ctx stops them once started, as
// they stop at any other time: their start is not cut short. A second
// signal ends the program at once, as it would without Run.
func Run(ctx context.Context, apps []App, opts ...actor.Option) error {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	context.AfterFunc(ctx, stop)
	r, err := Start(context.Background(), apps, opts...)
	if err != nil {
		return err
	}
	select {
	case <-ctx.Done():
	case <-r.Done():
	}
	reason := r.Err()
	if err := r.stopAll(context.Background()); err != nil && reason == nil {
		reason = err
	}
	r.finish(nil)
	return reason
}
