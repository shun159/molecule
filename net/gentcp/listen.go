package gentcp

import (
	"context"
	"errors"
	"net"
	"sync"

	"github.com/shun159/molecule/actor"
	"github.com/shun159/molecule/proc"
)

// ListenSocket is a listening socket, owned by a process: it closes when
// its owner exits, or on Close.
type ListenSocket struct {
	PID  proc.PID
	ln   net.Listener
	opts Options

	closed   context.Context // done when the listening socket is closed
	accepted chan accepted

	mu        sync.Mutex
	waiting   int // Accept calls waiting
	accepting int // goroutines accepting, or holding a connection
}

type accepted struct {
	conn net.Conn
	err  error
}

// Listen listens on addr, owned by owner, like gen_tcp:listen. The sockets
// it accepts take opts.
func Listen(ctx context.Context, owner *proc.Self, addr string, opts Options) (*ListenSocket, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	pid, err := owner.Node().Start(ctx, listener(ln, owner.PID()))
	if err != nil {
		ln.Close()
		return nil, err
	}
	closed, _ := owner.Node().Watch(context.Background(), pid)
	return &ListenSocket{PID: pid, ln: ln, opts: opts, closed: closed, accepted: make(chan accepted)}, nil
}

// listener is the process of ln, owned by owner: it closes ln when asked,
// or when owner or itself dies.
func listener(ln net.Listener, owner proc.PID) func(*proc.Self) error {
	return func(s *proc.Self) error {
		s.SetLabel("gentcp listener " + ln.Addr().String())
		context.AfterFunc(s.Context(), func() { ln.Close() })
		defer ln.Close()
		watch := s.Monitor(owner)
		s.InitAck(nil)
		for {
			msg, err := s.Receive(context.Background())
			if err != nil {
				return err
			}
			if closing(s, msg, watch, ln) {
				return nil
			}
		}
	}
}

// closing handles msg to the listener of ln, and reports whether it ends:
// asked to close, or its owner, watched by watch, gone.
func closing(s *proc.Self, msg any, watch proc.Ref, ln net.Listener) bool {
	switch m := msg.(type) {
	case actor.CallMsg:
		if _, ok := m.Req.(closeReq); ok {
			ln.Close()
			actor.SendReply(s, m.From, nil)
			return true
		}
	case proc.DownMsg:
		return m.Ref == watch
	}
	return false
}

// Addr returns the address listened on.
func (l *ListenSocket) Addr() net.Addr { return l.ln.Addr() }

// Accept waits for a connection and returns its socket, owned by owner,
// like gen_tcp:accept. Several processes may accept at once. The wait
// ends with ctx, or the death of owner; a connection arriving then waits
// for the next Accept.
func (l *ListenSocket) Accept(ctx context.Context, owner *proc.Self) (Socket, error) {
	done := l.wait()
	defer done()
	select {
	case a := <-l.accepted:
		return l.took(a, owner)
	case <-l.closed.Done():
		return Socket{}, ErrClosed
	case <-ctx.Done():
		return Socket{}, ctx.Err()
	case <-owner.Done():
		return Socket{}, owner.ExitReason()
	}
}

// wait counts one more waiting to accept, a goroutine accepting for it if
// none is spare, and returns the func that counts it done.
func (l *ListenSocket) wait() (done func()) {
	l.mu.Lock()
	l.waiting++
	if l.accepting < l.waiting {
		l.accepting++
		go l.accept()
	}
	l.mu.Unlock()
	return func() {
		l.mu.Lock()
		l.waiting--
		l.mu.Unlock()
	}
}

// took returns the socket of a, owned by owner, or why there is none.
func (l *ListenSocket) took(a accepted, owner *proc.Self) (Socket, error) {
	if errors.Is(a.err, net.ErrClosed) {
		return Socket{}, ErrClosed
	}
	if a.err != nil {
		return Socket{}, a.err
	}
	opts := l.opts
	opts.Node = owner.Node()
	return Start(a.conn, owner.PID(), opts), nil
}

// accept accepts one connection, and holds it until an Accept takes it or
// the listening socket closes.
func (l *ListenSocket) accept() {
	conn, err := l.ln.Accept()
	select {
	case l.accepted <- accepted{conn, err}:
	case <-l.closed.Done():
		if conn != nil {
			conn.Close()
		}
	}
	l.mu.Lock()
	l.accepting--
	l.mu.Unlock()
}

// Close closes the listening socket.
func (l *ListenSocket) Close(ctx context.Context, caller actor.Caller) error {
	_, err := actor.Call(ctx, caller, l.PID, closeReq{})
	var exit *actor.ExitError
	if errors.As(err, &exit) {
		return nil // closed already
	}
	return err
}
