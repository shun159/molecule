package proc

import (
	"context"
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

	got := make(chan any, 1)
	pid := n.Spawn(func(s *Self) error {
		msg, err := s.Receive(context.Background())
		got <- msg
		return err
	})
	n.Send(pid, "hello")
	if msg := <-got; msg != "hello" {
		t.Fatalf("received %v, want hello", msg)
	}
}
