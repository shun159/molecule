package genserver_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/shun159/molecule/actor"
	"github.com/shun159/molecule/behaviours/gen"
	"github.com/shun159/molecule/behaviours/genserver"
	"github.com/shun159/molecule/internal/testlog"
	"github.com/shun159/molecule/proc"
)

var errBoom = errors.New("boom")

func TestCounterPure(t *testing.T) {
	var from genserver.From[int]
	n, effs := Counter{}.HandleCall(3, Reset{}, from)
	if n != 0 || !reflect.DeepEqual(effs, actor.Do(actor.Reply{To: from.From, Value: 3})) {
		t.Errorf("HandleCall(3, Reset) = %d, %#v", n, effs)
	}
	if n, effs := (Counter{}).HandleCast(3, Add{4}); n != 7 || effs != nil {
		t.Errorf("HandleCast(3, Add{4}) = %d, %#v", n, effs)
	}
}

// echo implements all the optional callbacks: infos it logs in its state,
// Terminate it reports to the observer.
type echo struct{ observer proc.PID }

type echoState struct {
	infos    []any
	observer proc.PID
}

type stopped struct{ reason error }

func (e echo) Init(proc.PID) (echoState, []actor.Effect, error) {
	return echoState{observer: e.observer}, nil, nil
}

func (echo) HandleCall(s echoState, req string, from genserver.From[string]) (echoState, []actor.Effect) {
	if req == "stop" {
		return s, actor.Do(from.Reply("bye"), actor.Stop{Reason: errBoom})
	}
	return s, actor.Do(from.Reply(req))
}

func (echo) HandleCast(s echoState, _ struct{}) (echoState, []actor.Effect) { return s, nil }

func (echo) HandleInfo(s echoState, msg any) (echoState, []actor.Effect) {
	s.infos = append(s.infos[:len(s.infos):len(s.infos)], msg)
	return s, nil
}

func (echo) Terminate(s echoState, reason error) []actor.Effect {
	return actor.Do(actor.Send{To: s.observer, Msg: stopped{reason}})
}

func collector(n *proc.Node) (proc.PID, <-chan any) {
	ch := make(chan any, 16)
	pid := n.Spawn(func(s *proc.Self) error {
		for {
			msg, err := s.Receive(context.Background())
			if err != nil {
				return err
			}
			ch <- msg
		}
	})
	return pid, ch
}

func kill(n *proc.Node, pid proc.PID) {
	ctx, stop := n.Watch(context.Background(), pid)
	defer stop()
	n.Spawn(func(s *proc.Self) error { s.Exit(pid, proc.Kill); return nil })
	<-ctx.Done()
}

func TestOptionalCallbacks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proc.NewNode("")
		ctx := context.Background()
		observer, events := collector(n)
		defer kill(n, observer)

		e, err := genserver.Start(ctx, echo{observer}, actor.OnNode(n))
		if err != nil {
			t.Fatal(err)
		}
		n.Send(e.Dest().(proc.PID), "info")
		if v, err := e.Call(ctx, n, "hi"); v != "hi" || err != nil {
			t.Errorf("Call = %q, %v", v, err)
		}
		s, _ := gen.GetState(ctx, n, e.Dest())
		if got := s.(echoState).infos; !reflect.DeepEqual(got, []any{"info"}) {
			t.Errorf("infos = %v", got)
		}
		if v, _ := e.Call(ctx, n, "stop"); v != "bye" {
			t.Errorf("stop = %q", v)
		}
		if ev := <-events; ev != (stopped{errBoom}) {
			t.Errorf("Terminate reported %#v", ev)
		}

		// Counter has neither: infos are dropped and it keeps running.
		c, _ := genserver.Start(ctx, Counter{}, actor.OnNode(n))
		defer kill(n, c.Dest().(proc.PID))
		n.Send(c.Dest().(proc.PID), "info")
		if v, err := c.Call(ctx, n, Get{}); v != 0 || err != nil {
			t.Errorf("Call after an info = %d, %v", v, err)
		}
	})
}

// An info a server without HandleInfo drops is logged, as OTP does; a
// CallAbandoned, which any server may get, is not.
func TestInfoDroppedWarns(t *testing.T) {
	rec, logger := testlog.New()
	n := proc.NewNode("", proc.WithLogger(logger))
	ctx := context.Background()
	c, err := genserver.Start(ctx, Counter{}, actor.OnNode(n))
	if err != nil {
		t.Fatal(err)
	}
	defer kill(n, c.Dest().(proc.PID))
	n.Send(c.Dest().(proc.PID), "info")
	n.Send(c.Dest().(proc.PID), actor.CallAbandoned{})
	if _, err := c.Call(ctx, n, Get{}); err != nil { // both handled by now
		t.Fatal(err)
	}
	warned := rec.Records("genserver: info dropped, the behaviour has no HandleInfo")
	if len(warned) != 1 || warned[0].Attrs["msg"] != "info" {
		t.Errorf("warnings %+v, want one of the info", warned)
	}
}

func TestBadMessage(t *testing.T) {
	n := proc.NewNode("")
	ctx := context.Background()
	for _, send := range []func(actor.Dest){
		func(d actor.Dest) {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			actor.Call(ctx, n, d, "not a CounterReq")
		},
		func(d actor.Dest) { actor.SendCast(n, d, "not an Add") },
	} {
		c, _ := genserver.Start(ctx, Counter{}, actor.OnNode(n))
		down, stop := n.Watch(ctx, c.Dest().(proc.PID))
		send(c.Dest())
		select {
		case <-down.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("server kept running after a bad message")
		}
		stop()
		var bad *genserver.BadMessageError
		if !errors.As(context.Cause(down), &bad) || bad.Msg == nil {
			t.Errorf("exit reason = %v", context.Cause(down))
		}
	}
}

func TestWrongReplyType(t *testing.T) {
	n := proc.NewNode("")
	pid := n.Spawn(func(s *proc.Self) error {
		msg, err := s.Receive(context.Background())
		if err != nil {
			return err
		}
		actor.SendReply(s, msg.(actor.CallMsg).From, "not an int")
		return nil
	})
	_, err := genserver.NewRef[CounterReq, int, Add](pid).Call(context.Background(), n, Get{})
	if err == nil {
		t.Error("Call accepted a reply of the wrong type")
	}
}

func TestCallErrors(t *testing.T) {
	n := proc.NewNode("")
	ref := genserver.RefFor(Counter{}, actor.Local("nobody"))
	if v, err := ref.Call(context.Background(), n, Get{}); v != 0 || !errors.Is(err, proc.NoProc) {
		t.Errorf("Call = %d, %v", v, err)
	}
	ref.Cast(n, Add{1}) // dropped
}

// relay forwards Get to a counter without waiting, through CallEffect, and
// replies to its own caller when the response arrives.
type relay struct {
	counter genserver.Ref[CounterReq, int, Add]
}

type relayState struct {
	pending map[int]genserver.From[int]
	next    int
}

func (relay) Init(proc.PID) (relayState, []actor.Effect, error) {
	return relayState{pending: map[int]genserver.From[int]{}}, nil, nil
}

func (r relay) HandleCall(s relayState, _ Get, from genserver.From[int]) (relayState, []actor.Effect) {
	pending := maps.Clone(s.pending)
	pending[s.next] = from
	return relayState{pending: pending, next: s.next + 1}, actor.Do(r.counter.CallEffect(Get{}, s.next))
}

func (relay) HandleCast(s relayState, _ struct{}) (relayState, []actor.Effect) { return s, nil }

func (relay) HandleInfo(s relayState, msg any) (relayState, []actor.Effect) {
	resp, ok := msg.(actor.Response)
	if !ok {
		return s, nil
	}
	from := s.pending[resp.Tag.(int)]
	pending := maps.Clone(s.pending)
	delete(pending, resp.Tag.(int))
	return relayState{pending: pending, next: s.next}, actor.Do(from.Reply(resp.Value.(int)))
}

func TestCallEffect(t *testing.T) {
	n := proc.NewNode("")
	ctx := context.Background()
	counter, _ := genserver.Start(ctx, Counter{Initial: 42}, actor.OnNode(n))
	r, _ := genserver.Start(ctx, relay{counter}, actor.OnNode(n))
	if v, err := r.Call(ctx, n, Get{}); v != 42 || err != nil {
		t.Errorf("relayed Get = %d, %v", v, err)
	}
	counter.Cast(n, Add{1})
	if v, err := r.Call(ctx, n, Get{}); v != 43 || err != nil {
		t.Errorf("relayed Get = %d, %v", v, err)
	}
}

func TestStartLink(t *testing.T) {
	n := proc.NewNode("")
	got := make(chan int, 1)
	n.Spawn(func(s *proc.Self) error {
		c, err := genserver.StartLink(context.Background(), s, Counter{Initial: 1})
		if err != nil {
			return err
		}
		c.Cast(s, Add{1})
		v, err := c.Call(context.Background(), s, Get{})
		if err != nil {
			return err
		}
		got <- v
		return nil
	})
	if v := <-got; v != 2 {
		t.Errorf("Get = %d", v)
	}
}

// validator replies nil errors, which arrive as untyped nil.
type validator struct{}

func (validator) Init(proc.PID) (struct{}, []actor.Effect, error) { return struct{}{}, nil, nil }

func (validator) HandleCall(s struct{}, n int, from genserver.From[error]) (struct{}, []actor.Effect) {
	if n < 0 {
		return s, actor.Do(from.Reply(errBoom))
	}
	return s, actor.Do(from.Reply(nil))
}

func (validator) HandleCast(s struct{}, _ struct{}) (struct{}, []actor.Effect) { return s, nil }

func TestNilReply(t *testing.T) {
	n := proc.NewNode("")
	ctx := context.Background()
	v, _ := genserver.Start(ctx, validator{}, actor.OnNode(n))
	if rep, err := v.Call(ctx, n, 1); rep != nil || err != nil {
		t.Errorf("Call(1) = %v, %v; want a nil reply", rep, err)
	}
	if rep, err := v.Call(ctx, n, -1); rep != errBoom || err != nil {
		t.Errorf("Call(-1) = %v, %v", rep, err)
	}
}

// warmer finishes its initialization in HandleContinue, after Start has
// returned, and knows its own PID.
type warmer struct{}

type warmState struct {
	self   proc.PID
	warmed bool
}

func (warmer) Init(self proc.PID) (warmState, []actor.Effect, error) {
	return warmState{self: self}, actor.Do(actor.Continue{Msg: "warm up"}), nil
}

func (warmer) HandleContinue(s warmState, msg any) (warmState, []actor.Effect) {
	s.warmed = msg == "warm up"
	return s, nil
}

func (warmer) HandleCall(s warmState, _ struct{}, from genserver.From[warmState]) (warmState, []actor.Effect) {
	return s, actor.Do(from.Reply(s))
}

func (warmer) HandleCast(s warmState, _ struct{}) (warmState, []actor.Effect) { return s, nil }

func TestHandleContinue(t *testing.T) {
	n := proc.NewNode("")
	ctx := context.Background()
	w, err := genserver.Start(ctx, warmer{}, actor.OnNode(n))
	if err != nil {
		t.Fatal(err)
	}
	s, err := w.Call(ctx, n, struct{}{})
	if err != nil || !s.warmed || s.self != w.Dest() {
		t.Errorf("state = %+v, %v; want warmed, with self %v", s, err, w.Dest())
	}
}

// cold returns actor.Continue without a HandleContinue.
type cold struct{}

func (cold) Init(proc.PID) (int, []actor.Effect, error) {
	return 0, actor.Do(actor.Continue{Msg: "oops"}), nil
}

func (cold) HandleCall(n int, _ struct{}, _ genserver.From[int]) (int, []actor.Effect) {
	return n, nil
}
func (cold) HandleCast(n int, _ struct{}) (int, []actor.Effect) { return n, nil }

func TestNoHandleContinue(t *testing.T) {
	n := proc.NewNode("")
	reasons := make(chan error, 1)
	// The server stops right after starting: learn of it through the link
	// of a parent trapping exits, which cannot miss it.
	n.Spawn(func(s *proc.Self) error {
		s.TrapExit(true)
		if _, err := genserver.StartLink(context.Background(), s, cold{}); err != nil {
			return err
		}
		msg, err := s.Receive(context.Background())
		if err != nil {
			return err
		}
		reasons <- msg.(proc.ExitMsg).Reason
		return nil
	})
	if r := <-reasons; r != genserver.ErrNoHandleContinue {
		t.Errorf("exit reason = %v", r)
	}
}

func TestRefStop(t *testing.T) {
	rec := make(chan any, 1)
	n := proc.NewNode("")
	ctx := context.Background()
	observer := n.Spawn(func(s *proc.Self) error {
		msg, err := s.Receive(ctx)
		rec <- msg
		return err
	})
	e, err := genserver.Start(ctx, echo{observer}, actor.OnNode(n))
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Stop(ctx, n); err != nil {
		t.Fatal(err)
	}
	if got := <-rec; got != (stopped{proc.Normal}) {
		t.Errorf("Terminate got %#v", got)
	}
}

// logServer keeps what it is sent, its other callbacks by Default.
type logServer struct{ genserver.Default[[]string] }

func (logServer) HandleInfo(log []string, msg any) ([]string, []actor.Effect) {
	return append(log[:len(log):len(log)], fmt.Sprint(msg)), nil
}

// castOnly takes casts, and no calls.
type castOnly struct{ genserver.Default[int] }

func (castOnly) HandleCast(n int, by int) (int, []actor.Effect) { return n + by, nil }

func TestDefault(t *testing.T) {
	n := proc.NewNode("")
	ctx := context.Background()
	l, err := genserver.Start(ctx, logServer{}, actor.OnNode(n))
	if err != nil {
		t.Fatal(err)
	}
	pid, _ := l.Dest().WhereIs(n)
	n.Send(pid, "hello")
	if s, err := gen.GetState(ctx, n, pid); err != nil || !reflect.DeepEqual(s, []string{"hello"}) {
		t.Errorf("state %v, %v", s, err)
	}
	// It takes no call: one stops it.
	if _, err := actor.Call(ctx, n, pid, "call"); err == nil {
		t.Error("call answered")
	}

	c, err := genserver.Start(ctx, castOnly{}, actor.OnNode(n))
	if err != nil {
		t.Fatal(err)
	}
	c.Cast(n, 2)
	cpid, _ := c.Dest().WhereIs(n)
	if s, err := gen.GetState(ctx, n, cpid); err != nil || s != 2 {
		t.Errorf("state %v, %v", s, err)
	}
}

// tally adds the casts it gets, and answers calls with the sum.
type tally struct{ genserver.Default[int] }

type sum struct{}

func (tally) HandleCall(n int, _ sum, from genserver.From[int]) (int, []actor.Effect) {
	return n, actor.Do(from.Reply(n))
}

func (tally) HandleCast(n int, by int) (int, []actor.Effect) { return n + by, nil }

func TestSendRequest(t *testing.T) {
	n := proc.NewNode("")
	ctx := context.Background()
	ref, err := genserver.Start(ctx, tally{}, actor.OnNode(n))
	if err != nil {
		t.Fatal(err)
	}
	ref.Cast(n, 3)
	p := ref.SendRequest(n, sum{})
	if v, err := p.Wait(ctx); v != 3 || err != nil {
		t.Errorf("SendRequest: %v, %v", v, err)
	}
}

// vault keeps a secret, and panics on a cast; its reports hide the secret.
type vault struct{ genserver.Default[string] }

func (vault) Init(proc.PID) (string, []actor.Effect, error) { return "s3cr3t", nil, nil }

func (vault) HandleCast(string, struct{}) (string, []actor.Effect) { panic("boom") }

func (vault) FormatStatus(st actor.Status) actor.Status {
	st.State = "redacted"
	return st
}

func TestFormatStatus(t *testing.T) {
	rec, logger := testlog.New()
	n := proc.NewNode("", proc.WithLogger(logger))
	ctx := context.Background()
	ref, err := genserver.Start(ctx, vault{}, actor.OnNode(n))
	if err != nil {
		t.Fatal(err)
	}
	pid, _ := ref.Dest().WhereIs(n)
	gone, stop := n.Watch(ctx, pid)
	defer stop()
	ref.Cast(n, struct{}{})
	<-gone.Done()
	reports := rec.Records("behaviour terminating")
	if len(reports) != 1 || reports[0].Attrs["state"] != "redacted" {
		t.Fatalf("reports %+v", reports)
	}
	for _, r := range rec.Records("") {
		for _, v := range r.Attrs {
			if strings.Contains(v, "s3cr3t") {
				t.Errorf("secret logged: %+v", r)
			}
		}
	}
}

// clocked answers with the time of the clock it is given.
type clocked struct {
	genserver.Default[struct{}]
	now func() time.Time
}

func (c clocked) WithClock(now func() time.Time) any { c.now = now; return c }

func (c clocked) HandleCall(st struct{}, _ struct{}, from genserver.From[time.Time]) (struct{}, []actor.Effect) {
	return st, actor.Do(from.Reply(c.now()))
}

// A Clocked server in a process reads the time.
func TestClocked(t *testing.T) {
	n := proc.NewNode("")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, err := genserver.Start(ctx, clocked{}, actor.OnNode(n))
	if err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	got, err := c.Call(ctx, n, struct{}{})
	if err != nil || got.Before(before) || got.After(time.Now()) {
		t.Errorf("%v, %v: want the time", got, err)
	}
}

// stuck handles its first info by waiting until released.
type stuck struct {
	genserver.Default[struct{}]
	release chan struct{}
}

func (s stuck) HandleInfo(st struct{}, _ any) (struct{}, []actor.Effect) {
	<-s.release
	return st, nil
}

// A server falling behind past WithMaxMessages is killed.
func TestMaxMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, logger := testlog.New()
		n := proc.NewNode("", proc.WithLogger(logger))
		release := make(chan struct{})
		r, err := genserver.Start(context.Background(), stuck{release: release}, actor.WithMaxMessages(2), actor.OnNode(n))
		if err != nil {
			t.Fatal(err)
		}
		pid := r.Dest().(proc.PID)
		ctx, cancel := n.Watch(context.Background(), pid)
		defer cancel()
		n.Send(pid, 0) // handled, stuck
		synctest.Wait()
		n.Send(pid, 1)
		n.Send(pid, 2)
		synctest.Wait()
		if !n.IsAlive(pid) {
			t.Fatal("killed at its limit")
		}
		n.Send(pid, 3)
		<-ctx.Done()
		if err := context.Cause(ctx); !errors.Is(err, proc.MailboxFull) {
			t.Errorf("exited with %v", err)
		}
		close(release)
	})
}
