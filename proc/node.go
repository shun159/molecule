package proc

import (
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
)

// DefaultNodeName is the name of Default when Init did not run, and of a
// node NewNode is given an empty name for.
const DefaultNodeName = "nonode@nohost"

// Node is a runtime instance that owns a set of local processes, the
// counterpart of an Erlang node. Several nodes may live in one OS process,
// which is handy for testing distribution.
type Node struct {
	name     string
	creation uint32
	nextID   atomic.Uint64
	nextRef  atomic.Uint64
	procs    procTable
	aliases  aliasTable

	dist       atomic.Pointer[Distribution] // nil until Distribute
	remoteMons remoteMonTable
	nodes      nodeTable

	spawned, exited, crashed atomic.Uint64

	regMu sync.Mutex
	names map[string]PID // guarded by regMu, as is process.name

	logger *slog.Logger // nil: slog.Default()
	events func(any)    // see WithEvents
}

// NewNode creates a node. Each node gets a fresh, non-zero creation so
// PIDs from a previous node with the same name are never mistaken as alive.
func NewNode(name string, opts ...Option) *Node {
	if name == "" {
		name = DefaultNodeName
	}
	n := &Node{name: name, creation: rand.Uint32() | 1, names: make(map[string]PID)}
	for _, opt := range opts {
		opt(n)
	}
	return n
}

// Default returns the node of the program: the one Init made, or, if
// Init did not run first, one named DefaultNodeName, as the node of an
// Erlang system not distributed. It is the same node for the life of the
// program.
func Default() *Node { return programNode.get() }

// Init makes the node of the program, which Default returns, as erl
// -sname names an Erlang node: once, at the start of main, before any use
// of Default. Its name goes into every PID of the node, and does not
// change afterwards. Init returns ErrInitialized if the node of the
// program is already made.
func Init(name string, opts ...Option) error { return programNode.init(name, opts) }

// Spawn starts fn in a new process on the node of the program, like
// spawn/1; see Node.Spawn.
func Spawn(fn func(*Self) error) PID { return Default().Spawn(fn) }

// Send sends msg to to from the node of the program, like !; see
// Node.Send.
func Send(to PID, msg any) { Default().Send(to, msg) }

// ErrInitialized is returned by Init once the node of the program is made.
var ErrInitialized = errors.New("proc: the node of the program is already made")

var programNode defaultNode

// defaultNode is made once: by init, or by the first get.
type defaultNode struct {
	mu sync.Mutex
	n  atomic.Pointer[Node]
}

func (d *defaultNode) get() *Node {
	if n := d.n.Load(); n != nil {
		return n
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.n.Load() == nil {
		d.n.Store(NewNode(DefaultNodeName))
	}
	return d.n.Load()
}

func (d *defaultNode) init(name string, opts []Option) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.n.Load() != nil {
		return ErrInitialized
	}
	d.n.Store(NewNode(name, opts...))
	return nil
}

// Name returns the node name.
func (n *Node) Name() string { return n.name }

// Node returns n itself, so a Node can stand in for a process (whose
// Self.Node returns its node) where only the node matters.
func (n *Node) Node() *Node { return n }

// Spawn starts fn in a new process on n and returns its PID.
func (n *Node) Spawn(fn func(*Self) error) PID {
	return n.spawn(fn).pid
}

// Send delivers msg to the mailbox of to. Like Erlang's !, it never fails:
// messages to dead, stale or unreachable processes are silently dropped.
func (n *Node) Send(to PID, msg any) {
	if p := n.lookup(to); p != nil {
		p.push(msg)
		return
	}
	if d := n.remote(to); d != nil {
		d.Send(to, msg)
	}
}

// NewPID returns a new PID of n for a process n does not run, such as one
// simulated by gensim. No process of n ever has it.
func (n *Node) NewPID() PID {
	return PID{node: n.name, creation: n.creation, id: n.nextID.Add(1)}
}

// MakeRef returns a new unique reference.
func (n *Node) MakeRef() Ref {
	return Ref{node: n.name, creation: n.creation, id: n.nextRef.Add(1)}
}

// IsAlive reports whether the local process pid is alive. It always
// returns false for remote PIDs.
func (n *Node) IsAlive(pid PID) bool {
	p := n.lookup(pid)
	return p != nil && !p.dead.Load()
}

func (n *Node) isLocal(pid PID) bool {
	return pid.node == n.name && pid.creation == n.creation
}

// missing is the reason a process not found is down: NoProc, of this node,
// or NoConnection, of another, not connected.
func (n *Node) missing(pid PID) error {
	if n.isLocal(pid) {
		return NoProc
	}
	return NoConnection
}

func (n *Node) lookup(pid PID) *process {
	if !n.isLocal(pid) {
		return nil
	}
	return n.procs.get(pid.id)
}

func (n *Node) spawn(fn func(*Self) error) *process {
	p := n.register()
	go p.run(fn)
	return p
}

// register creates a process and makes it reachable by PID without
// starting it, so links can be set up before it runs.
func (n *Node) register() *process {
	p := newProcess(n, PID{node: n.name, creation: n.creation, id: n.nextID.Add(1)})
	n.procs.put(p.pid.id, p)
	n.spawned.Add(1)
	return p
}

// sendExit delivers an exit signal from from to to.
func (n *Node) sendExit(from, to PID, reason error, viaLink bool) {
	if p := n.lookup(to); p != nil {
		p.signalExit(from, reason, viaLink)
		return
	}
	if d := n.remote(to); d != nil {
		d.Exit(from, to, reason, viaLink)
	}
}
