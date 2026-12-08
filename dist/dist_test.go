package dist_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shun159/molecule/actor"
	"github.com/shun159/molecule/behaviours/gen"
	"github.com/shun159/molecule/behaviours/genserver"
	"github.com/shun159/molecule/dist"
	"github.com/shun159/molecule/proc"
)

// cluster starts distributed nodes on loopback, which find each other by
// name.
func cluster(t testing.TB, cookie string, names ...string) ([]*proc.Node, []*dist.Dist) {
	t.Helper()
	var mu sync.Mutex
	addrs := map[string]string{}
	resolve := func(node string) (string, bool) {
		mu.Lock()
		defer mu.Unlock()
		a, ok := addrs[node]
		return a, ok
	}
	var nodes []*proc.Node
	var dists []*dist.Dist
	for _, name := range names {
		n := proc.NewNode(name)
		d, err := dist.Start(dist.Config{Listen: "127.0.0.1:0", Cookie: cookie, Resolve: resolve, Node: n})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(d.Stop)
		mu.Lock()
		addrs[name] = d.Addr().String()
		mu.Unlock()
		nodes = append(nodes, n)
		dists = append(dists, d)
	}
	return nodes, dists
}

// inbox is a process trapping exits, handing what it receives to a
// channel, and running the functions sent to it.
func inbox(n *proc.Node) (proc.PID, <-chan any) {
	ch := make(chan any, 64)
	pid := n.Spawn(func(s *proc.Self) error {
		s.TrapExit(true)
		for {
			msg, err := s.Receive(context.Background())
			if err != nil {
				return err
			}
			if fn, ok := msg.(func(*proc.Self)); ok {
				fn(s)
				continue
			}
			ch <- msg
		}
	})
	return pid, ch
}

// in runs fn in the process pid, an inbox of n, and waits for it.
func in(n *proc.Node, pid proc.PID, fn func(*proc.Self)) {
	done := make(chan struct{})
	n.Send(pid, func(s *proc.Self) {
		fn(s)
		close(done)
	})
	<-done
}

func next(t *testing.T, ch <-chan any) any {
	t.Helper()
	select {
	case m := <-ch:
		return m
	case <-time.After(5 * time.Second):
		t.Fatal("nothing received")
		return nil
	}
}

// Ping carries a PID, as messages often do.
type Ping struct {
	From proc.PID
	N    int
}

func init() { dist.Register(Ping{}) }

func TestSend(t *testing.T) {
	nodes, dists := cluster(t, "secret", "a@test", "b@test")
	a, b := nodes[0], nodes[1]
	pa, ca := inbox(a)
	pb, cb := inbox(b)
	for i := range 100 {
		a.Send(pb, Ping{pa, i})
	}
	for i := range 100 {
		if m := next(t, cb); m != (Ping{pa, i}) {
			t.Fatalf("got %#v, want ping %d", m, i)
		}
	}
	// The PID that came is the PID of a process of a.
	b.Send(pa, "pong")
	if m := next(t, ca); m != "pong" {
		t.Errorf("got %#v", m)
	}
	b.Register("echo", pb)
	a.SendName("b@test", "echo", "by name")
	if m := next(t, cb); m != "by name" {
		t.Errorf("got %#v", m)
	}
	if got := dists[0].Nodes(); len(got) != 1 || got[0] != "b@test" {
		t.Errorf("a is connected to %v", got)
	}
}

// greeter is a genserver answering calls with a greeting.
type greeter struct{}

func (greeter) Init(proc.PID) (int, []actor.Effect, error) { return 0, nil, nil }

func (greeter) HandleCall(n int, name string, from genserver.From[string]) (int, []actor.Effect) {
	return n + 1, actor.Do(from.Reply(fmt.Sprintf("hello %s, #%d", name, n+1)))
}

func (greeter) HandleCast(n int, _ struct{}) (int, []actor.Effect) { return n, nil }

func TestCall(t *testing.T) {
	nodes, _ := cluster(t, "secret", "a@test", "b@test")
	a, b := nodes[0], nodes[1]
	ctx := context.Background()
	ref, err := genserver.Start(ctx, greeter{}, actor.OnNode(b))
	if err != nil {
		t.Fatal(err)
	}
	pid, _ := ref.Dest().WhereIs(b)
	remote := genserver.RefFor(greeter{}, pid)
	for i := range 3 {
		got, err := remote.Call(ctx, a, "a")
		if want := fmt.Sprintf("hello a, #%d", i+1); err != nil || got != want {
			t.Errorf("call: %q, %v; want %q", got, err, want)
		}
	}
	// A server gone, the call fails with its exit reason.
	ref.Stop(ctx, b)
	if _, err := remote.Call(ctx, a, "a"); !errors.Is(err, proc.NoProc) && !errors.Is(err, proc.Normal) {
		t.Errorf("call to a server gone: %v", err)
	}
}

func TestLinkAndMonitor(t *testing.T) {
	nodes, _ := cluster(t, "secret", "a@test", "b@test")
	a, b := nodes[0], nodes[1]
	pa, ca := inbox(a)
	crash := b.Spawn(func(s *proc.Self) error {
		if _, err := s.Receive(context.Background()); err != nil {
			return err
		}
		return fmt.Errorf("%w: done", proc.Shutdown)
	})
	var ref proc.Ref
	in(a, pa, func(s *proc.Self) {
		s.Link(crash)
		ref = s.Monitor(crash)
	})
	a.Send(crash, "go")
	var exited, down bool
	for range 2 {
		switch m := next(t, ca).(type) {
		case proc.ExitMsg:
			exited = m.From == crash && errors.Is(m.Reason, proc.Shutdown) && m.Reason.Error() == "shutdown: done"
		case proc.DownMsg:
			down = m.Ref == ref && m.PID == crash && errors.Is(m.Reason, proc.Shutdown)
		}
	}
	if !exited || !down {
		t.Errorf("exit %v, down %v", exited, down)
	}

	// Kill crosses nodes as such.
	victim, _ := inbox(b)
	ctx, stop := a.Watch(context.Background(), victim)
	defer stop()
	in(a, pa, func(s *proc.Self) { s.Exit(victim, proc.Kill) })
	<-ctx.Done()
	if err := context.Cause(ctx); err != proc.Killed {
		t.Errorf("killed with %v", err)
	}
}

func TestDisconnect(t *testing.T) {
	nodes, dists := cluster(t, "secret", "a@test", "b@test")
	a, b := nodes[0], nodes[1]
	pa, ca := inbox(a)
	pb, cb := inbox(b)
	in(a, pa, func(s *proc.Self) { s.Link(pb) })
	in(b, pb, func(s *proc.Self) { s.Monitor(pa) })
	// The link and the monitor are in place once what follows them is
	// there.
	a.Send(pb, "sync")
	b.Send(pa, "sync")
	next(t, cb)
	next(t, ca)
	dists[0].Disconnect("b@test")
	if m := next(t, ca); m != (proc.ExitMsg{From: pb, Reason: proc.NoConnection}) {
		t.Errorf("at a: %#v", m)
	}
	var exited, down bool
	for range 2 {
		switch m := next(t, cb).(type) {
		case proc.ExitMsg:
			exited = m == proc.ExitMsg{From: pa, Reason: proc.NoConnection}
		case proc.DownMsg:
			down = m.PID == pa && m.Reason == proc.NoConnection
		}
	}
	if !exited || !down {
		t.Errorf("at b: exit %v, down %v", exited, down)
	}
	// Sending connects again.
	a.Send(pb, "again")
	if m := next(t, cb); m != "again" {
		t.Errorf("got %#v", m)
	}
}

func TestStopNode(t *testing.T) {
	nodes, dists := cluster(t, "secret", "a@test", "b@test")
	a, b := nodes[0], nodes[1]
	pa, ca := inbox(a)
	pb, _ := inbox(b)
	var ref proc.Ref
	in(a, pa, func(s *proc.Self) { ref = s.Monitor(pb) })
	if err := dists[0].Connect(context.Background(), "b@test"); err != nil {
		t.Fatal(err)
	}
	dists[1].Stop()
	if m := next(t, ca); m != (proc.DownMsg{Ref: ref, PID: pb, Reason: proc.NoConnection}) {
		t.Errorf("got %#v", m)
	}
	if err := dists[0].Connect(context.Background(), "b@test"); err == nil {
		t.Error("connected to a stopped node")
	}
}

func TestBadCookie(t *testing.T) {
	nodes, dists := clusterWith(t, map[string]dist.Config{"a@test": {Cookie: "one"}, "b@test": {Cookie: "two"}})
	if err := dists[0].Connect(context.Background(), "b@test"); !errors.Is(err, proc.NoConnection) {
		t.Errorf("Connect: %v", err)
	}
	pa, ca := inbox(nodes[0])
	pb, _ := inbox(nodes[1])
	in(nodes[0], pa, func(s *proc.Self) { s.Link(pb) })
	if m := next(t, ca); m != (proc.ExitMsg{From: pb, Reason: proc.NoConnection}) {
		t.Errorf("got %#v", m)
	}
}

// clusterWith starts the nodes a@test and b@test on loopback, configured
// each as given; Listen and Resolve are filled in.
func clusterWith(t *testing.T, cfgs map[string]dist.Config) ([]*proc.Node, []*dist.Dist) {
	t.Helper()
	var mu sync.Mutex
	addrs := map[string]string{}
	resolve := func(node string) (string, bool) {
		mu.Lock()
		defer mu.Unlock()
		a, ok := addrs[node]
		return a, ok
	}
	var nodes []*proc.Node
	var dists []*dist.Dist
	for _, name := range []string{"a@test", "b@test"} {
		n := proc.NewNode(name)
		cfg := cfgs[name]
		cfg.Listen, cfg.Resolve, cfg.Node = "127.0.0.1:0", resolve, n
		d, err := dist.Start(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(d.Stop)
		mu.Lock()
		addrs[name] = d.Addr().String()
		mu.Unlock()
		nodes = append(nodes, n)
		dists = append(dists, d)
	}
	return nodes, dists
}

// TestMaxFrame sends b a frame larger than its MaxFrame: b drops the
// connection, and the monitor through it fails.
func TestMaxFrame(t *testing.T) {
	nodes, _ := clusterWith(t, map[string]dist.Config{"b@test": {MaxFrame: 1 << 10}})
	a, b := nodes[0], nodes[1]
	pb, cb := inbox(b)
	a.Send(pb, "small")
	if m := next(t, cb); m != "small" {
		t.Fatalf("got %#v", m)
	}
	ctx, stop := a.Watch(context.Background(), pb)
	defer stop()
	a.Send(pb, strings.Repeat("x", 2<<10))
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("connection kept")
	}
	if err := context.Cause(ctx); err != proc.NoConnection {
		t.Errorf("cause %v", err)
	}
	select {
	case m := <-cb:
		t.Errorf("got %#v", m)
	default:
	}
}

func TestUnknownNode(t *testing.T) {
	_, dists := cluster(t, "secret", "a@test")
	if err := dists[0].Connect(context.Background(), "nobody@test"); !errors.Is(err, proc.NoConnection) {
		t.Errorf("Connect: %v", err)
	}
}

// TestSimultaneous has two nodes connect to each other at once: one
// connection is kept, and what both sent arrives.
func TestSimultaneous(t *testing.T) {
	for range 20 {
		nodes, dists := cluster(t, "secret", "a@test", "b@test")
		a, b := nodes[0], nodes[1]
		pa, ca := inbox(a)
		pb, cb := inbox(b)
		var wg sync.WaitGroup
		wg.Go(func() { a.Send(pb, "from a") })
		wg.Go(func() { b.Send(pa, "from b") })
		wg.Wait()
		if m := next(t, cb); m != "from a" {
			t.Errorf("b got %#v", m)
		}
		if m := next(t, ca); m != "from b" {
			t.Errorf("a got %#v", m)
		}
		for i, d := range dists {
			if got := d.Nodes(); len(got) != 1 {
				t.Errorf("node %d is connected to %v", i, got)
			}
		}
		dists[0].Stop()
		dists[1].Stop()
	}
}

// unregistered is a type gob does not know in an interface.
type unregistered struct{ X int }

func TestEncodeError(t *testing.T) {
	nodes, _ := cluster(t, "secret", "a@test", "b@test")
	a, b := nodes[0], nodes[1]
	pb, cb := inbox(b)
	a.Send(pb, "before")
	a.Send(pb, unregistered{1})
	a.Send(pb, Ping{N: 2})
	for _, want := range []any{"before", Ping{N: 2}} {
		if m := next(t, cb); m != want {
			t.Errorf("got %#v, want %#v", m, want)
		}
	}
}

func TestUnnamed(t *testing.T) {
	if _, err := dist.Start(dist.Config{Node: proc.NewNode("")}); err == nil {
		t.Error("an unnamed node distributed")
	}
}

// counter is a genserver counting the casts it gets, and telling the
// count on a call.
type counter struct{}

func (counter) Init(proc.PID) (int, []actor.Effect, error) { return 0, nil, nil }

func (counter) HandleCall(n int, _ string, from genserver.From[int]) (int, []actor.Effect) {
	return n, actor.Do(from.Reply(n))
}

func (counter) HandleCast(n int, by int) (int, []actor.Effect) { return n + by, nil }

func TestRemoteName(t *testing.T) {
	nodes, _ := cluster(t, "secret", "a@test", "b@test")
	a, b := nodes[0], nodes[1]
	ctx := context.Background()
	if _, err := genserver.Start(ctx, counter{}, actor.WithName(actor.Local("counter")), actor.OnNode(b)); err != nil {
		t.Fatal(err)
	}
	remote := genserver.NewRef[string, int, int](actor.Remote{Node: "b@test", Name: "counter"})
	remote.Cast(a, 2)
	remote.Cast(a, 3)
	if got, err := remote.Call(ctx, a, "count"); err != nil || got != 5 {
		t.Errorf("call: %v, %v", got, err)
	}
	nobody := genserver.NewRef[string, int, int](actor.Remote{Node: "b@test", Name: "nobody"})
	if _, err := nobody.Call(ctx, a, "count"); !errors.Is(err, proc.NoProc) {
		t.Errorf("call to nobody: %v", err)
	}
	// A Remote name of the node itself is resolved there.
	here := genserver.NewRef[string, int, int](actor.Remote{Node: "b@test", Name: "counter"})
	if got, err := here.Call(ctx, b, "count"); err != nil || got != 5 {
		t.Errorf("call from b: %v, %v", got, err)
	}
}

// observer monitors and requests the counter of b by name, and keeps what
// comes of it.
type observer struct{ genserver.Default[[]any] }

type watch struct{}

func (observer) HandleCast(log []any, _ watch) ([]any, []actor.Effect) {
	counter := actor.Remote{Node: "b@test", Name: "counter"}
	return log, actor.Do(
		actor.SendRequest{To: counter, Req: "count", Tag: "count"},
		actor.Monitor{Target: counter, Tag: "counter"},
	)
}

func (observer) HandleInfo(log []any, msg any) ([]any, []actor.Effect) {
	return append(log[:len(log):len(log)], msg), nil
}

func TestRemoteNameEffects(t *testing.T) {
	nodes, _ := cluster(t, "secret", "a@test", "b@test")
	a, b := nodes[0], nodes[1]
	ctx := context.Background()
	c, err := genserver.Start(ctx, counter{}, actor.WithName(actor.Local("counter")), actor.OnNode(b))
	if err != nil {
		t.Fatal(err)
	}
	cpid, _ := c.Dest().WhereIs(b)
	c.Cast(b, 7)
	o, err := genserver.Start(ctx, observer{}, actor.OnNode(a))
	if err != nil {
		t.Fatal(err)
	}
	opid, _ := o.Dest().WhereIs(a)
	o.Cast(a, watch{})
	log := func() []any {
		s, _ := gen.GetState(ctx, a, opid)
		return s.([]any)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(log()) < 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := log(); len(got) != 1 || got[0] != (actor.Response{Tag: "count", Value: 7}) {
		t.Fatalf("log %#v", got)
	}
	c.Stop(ctx, b)
	for len(log()) < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := log(); len(got) != 2 || got[1] != (actor.Down{Tag: "counter", PID: cpid, Reason: proc.Normal}) {
		t.Errorf("log %#v", got)
	}
}

func TestMonitorNodes(t *testing.T) {
	nodes, dists := cluster(t, "secret", "a@test", "b@test")
	pa, ca := inbox(nodes[0])
	in(nodes[0], pa, func(s *proc.Self) { s.MonitorNodes(true) })
	if err := dists[0].Connect(context.Background(), "b@test"); err != nil {
		t.Fatal(err)
	}
	if m := next(t, ca); m != (proc.NodeUp{Node: "b@test"}) {
		t.Errorf("got %#v", m)
	}
	dists[0].Disconnect("b@test")
	if m := next(t, ca); m != (proc.NodeDown{Node: "b@test"}) {
		t.Errorf("got %#v", m)
	}
}

// oracle is a genserver of typed requests, knowing one of them.
type oracle struct{}

type (
	known   struct{ actor.Req[oracle, int] }
	unknown struct{ actor.Req[oracle, int] }
	asked   struct {
		actor.Req[oracle, int]
		Q string
	}
)

func init() { dist.Register(known{}, unknown{}, asked{}) }

func (oracle) Init(proc.PID) (int, []actor.Effect, error) { return 0, nil, nil }

func (oracle) HandleCall(n int, req actor.Of[oracle], from genserver.From[any]) (int, []actor.Effect) {
	if r, ok := req.(known); ok {
		return n, actor.Do(r.Reply(from, 42))
	}
	return n, actor.Do(actor.Unknown(from, req))
}

func (oracle) HandleCast(n int, _ struct{}) (int, []actor.Effect) { return n, nil }

func TestUnknownRequest(t *testing.T) {
	nodes, _ := cluster(t, "secret", "a@test", "b@test")
	a, b := nodes[0], nodes[1]
	if _, err := genserver.Start(context.Background(), oracle{}, actor.WithName(actor.Local("oracle")), actor.OnNode(b)); err != nil {
		t.Fatal(err)
	}
	ref := actor.NewRef[oracle](actor.Remote{Node: "b@test", Name: "oracle"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if got, err := ref.Call(ctx, a, known{}); err != nil || got != 42 {
		t.Errorf("known: %v, %v", got, err)
	}
	// Told at once, not left waiting until ctx is done.
	var unk *actor.UnknownRequestError
	if _, err := ref.Call(ctx, a, unknown{}); !errors.As(err, &unk) || unk.Req != (unknown{}) {
		t.Errorf("unknown: %v", err)
	}
	if _, err := ref.Call(ctx, a, asked{Q: "why"}); !errors.As(err, &unk) || unk.Req != (asked{Q: "why"}) {
		t.Errorf("asked: %v", err)
	}
}
