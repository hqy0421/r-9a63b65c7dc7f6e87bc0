package session

import "sync"

// gate is the per-client pipeline limit. Each request that waits for a server response takes one
// slot before it is queued and gets it back when the request leaves the response queue. When every
// slot is taken, Acquire blocks, which stops the client goroutine reading more of the client's
// socket: backpressure propagates over TCP while other sessions keep running, because every
// session owns its own gate.
//
// Close makes every pending and future Acquire return false, so shutdown, a lost server or a
// client disconnect can always unblock a goroutine parked on the limit. After Close, Release stays
// harmless so teardown paths can drain the queue without special casing.
type gate struct {
	mu     sync.Mutex
	cond   *sync.Cond
	limit  int
	inUse  int
	closed bool
	// onWait runs once before the first blocking wait of each Acquire, without the gate lock. It
	// flushes the server connection: an unflushed request can never complete and free a slot, so a
	// client whose whole pipeline sits in the pgmux read buffer would otherwise deadlock.
	onWait func()
}

func newGate(limit int) *gate {
	if limit <= 0 {
		limit = 1
	}
	g := &gate{limit: limit}
	g.cond = sync.NewCond(&g.mu)
	return g
}

// Acquire takes one slot, blocking until one is free. It returns false if the gate closes first.
func (g *gate) Acquire() bool {
	return g.AcquireN(1)
}

// AcquireN takes n slots as one unit: it either reserves all of them or none. It returns false if
// the gate closes before all slots become available.
func (g *gate) AcquireN(n int) bool {
	g.mu.Lock()
	flushed := false
	for g.inUse+n > g.limit && !g.closed {
		if !flushed && g.onWait != nil {
			flushed = true
			fn := g.onWait
			g.mu.Unlock()
			fn()
			g.mu.Lock()
			continue
		}
		g.cond.Wait()
	}
	if g.closed {
		g.mu.Unlock()
		return false
	}
	g.inUse += n
	g.mu.Unlock()
	return true
}

// Release returns one slot.
func (g *gate) Release() { g.ReleaseN(1) }

// ReleaseN returns n slots and wakes goroutines waiting for capacity.
func (g *gate) ReleaseN(n int) {
	g.mu.Lock()
	g.inUse -= n
	if g.inUse < 0 {
		g.inUse = 0
	}
	g.cond.Broadcast()
	g.mu.Unlock()
}

// InUse reports how many slots are currently held. Tests use it to assert the queue/gate invariant.
func (g *gate) InUse() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inUse
}

// Close unblocks any Acquire and blocks all further acquisitions.
func (g *gate) Close() {
	g.mu.Lock()
	g.closed = true
	g.cond.Broadcast()
	g.mu.Unlock()
}
