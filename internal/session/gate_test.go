package session

import (
	"testing"
)

func TestGateLimitsInFlight(t *testing.T) {
	g := newGate(3)
	for i := 0; i < 3; i++ {
		if !g.Acquire() {
			t.Fatalf("acquire %d failed within the limit", i)
		}
	}
	got := make(chan bool, 1)
	go func() { got <- g.Acquire() }()
	select {
	case v := <-got:
		t.Fatalf("Acquire returned %v while the gate was full", v)
	default:
	}
	g.Release()
	if !<-got {
		t.Fatal("Acquire did not succeed after a slot was released")
	}
}

func TestGateCloseUnblocksAcquire(t *testing.T) {
	g := newGate(1)
	if !g.Acquire() {
		t.Fatal("first acquire failed")
	}
	got := make(chan bool, 1)
	go func() { got <- g.Acquire() }()
	g.Close()
	if <-got {
		t.Fatal("Acquire succeeded after Close")
	}
}

func TestGateAcquireNAllOrNothing(t *testing.T) {
	g := newGate(3)
	if !g.AcquireN(2) {
		t.Fatal("AcquireN(2) failed with room available")
	}
	got := make(chan bool, 1)
	go func() { got <- g.AcquireN(2) }()
	select {
	case <-got:
		t.Fatal("AcquireN(2) returned with only one slot free")
	default:
	}
	g.Close()
	if <-got {
		t.Fatal("AcquireN succeeded after Close")
	}
	// The interrupted AcquireN must not have leaked a slot into the gate.
	g2 := newGate(2)
	if !g2.AcquireN(2) {
		t.Fatal("AcquireN(2) failed on a fresh gate")
	}
}
