package proc

import (
	"context"
	"errors"
	"testing"
)

func TestDefault(t *testing.T) {
	n := Default()
	if n != Default() {
		t.Fatal("Default is not the same node each time")
	}
	if n.Name() != DefaultNodeName {
		t.Fatalf("Name = %q, want %q", n.Name(), DefaultNodeName)
	}
	if err := Init("late@host"); !errors.Is(err, ErrInitialized) {
		t.Fatalf("Init after Default = %v, want ErrInitialized", err)
	}

	got := make(chan any, 1)
	pid := Spawn(func(s *Self) error {
		msg, err := s.Receive(context.Background())
		got <- msg
		return err
	})
	if pid.Node() != DefaultNodeName {
		t.Fatalf("spawned on %s, want %s", pid.Node(), DefaultNodeName)
	}
	Send(pid, "hello")
	if msg := <-got; msg != "hello" {
		t.Fatalf("received %v, want hello", msg)
	}
}

func TestInit(t *testing.T) {
	var d defaultNode
	if err := d.init("a@host", []Option{WithCreation(7)}); err != nil {
		t.Fatal(err)
	}
	n := d.get()
	if n.Name() != "a@host" || n.creation != 7 {
		t.Fatalf("got %s creation %d, want a@host creation 7", n.Name(), n.creation)
	}
	if err := d.init("b@host", nil); !errors.Is(err, ErrInitialized) {
		t.Fatalf("second init = %v, want ErrInitialized", err)
	}
	if d.get() != n {
		t.Fatal("the node changed after a second init")
	}
}
