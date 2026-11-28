package session

import (
	"sync"

	"github.com/sanjeepan23/pgmux/internal/protocol"
)

// stage is the bounded buffer of server responses that the relay read but the client has not
// received yet. A dedicated writer goroutine drains it, so a blocked write to a slow client never
// stalls the relay. Both the number of staged messages and their total size are bounded.
//
// All methods are safe for concurrent use. Order is FIFO, which keeps the client's reply order
// identical to the order in which the server produced it.
type stage struct {
	mu     sync.Mutex
	cond   *sync.Cond
	msgs   []stagedMsg
	bytes  int  // summed wire size of queued messages that the writer has not popped yet
	limit  int  // maximum bytes; a single larger message is still accepted so the session cannot deadlock
	closed bool // no further Push is accepted; the writer drains what is queued unless aborted
	abort  bool // closed by Close: drop everything still queued once the in-flight write returns

	writeFn func(protocol.Message) error
	flushFn func() error
	// onWait runs once before the first time a Push blocks on the byte limit, without the stage
	// lock. Sessions use it to record that a slow client triggered response-buffer backpressure.
	onWait func()
}

type stagedMsg struct {
	m    protocol.Message
	size int
}

func newStage(limit int, writeFn func(protocol.Message) error, flushFn func() error) *stage {
	st := &stage{limit: limit, writeFn: writeFn, flushFn: flushFn}
	st.cond = sync.NewCond(&st.mu)
	return st
}

// Push hands one message to the writer. It blocks while the buffer is full, applying backpressure
// to the relay (and therefore to the server and, through the pipeline gate, to the client).
// A single message larger than the limit is accepted rather than deadlocking the session.
// It returns false after the stage is closed, when the message could not be staged.
func (st *stage) Push(m protocol.Message) bool {
	size := len(m.Body) + 5
	st.mu.Lock()
	waited := false
	for !st.closed && st.bytes+size > st.limit && len(st.msgs) > 0 {
		if !waited && st.onWait != nil {
			waited = true
			fn := st.onWait
			st.mu.Unlock()
			fn()
			st.mu.Lock()
			continue
		}
		st.cond.Wait()
	}
	if st.closed {
		st.mu.Unlock()
		return false
	}
	st.msgs = append(st.msgs, stagedMsg{m: m, size: size})
	st.bytes += size
	st.cond.Broadcast()
	st.mu.Unlock()
	return true
}

// pop returns the next message for the writer. It blocks while the queue is empty and returns
// ok=false once the stage is closed and no queued message remains to write.
func (st *stage) pop() (m protocol.Message, ok bool) {
	st.mu.Lock()
	for len(st.msgs) == 0 && !st.closed {
		st.cond.Wait()
	}
	if len(st.msgs) == 0 {
		st.mu.Unlock()
		return protocol.Message{}, false
	}
	sm := st.msgs[0]
	st.msgs = st.msgs[1:]
	st.bytes -= sm.size
	st.cond.Broadcast() // a blocked Push may now have room
	st.mu.Unlock()
	return sm.m, true
}

// drain writes queued messages in FIFO order until the stage is closed and the queue is empty.
// After an aborting Close, the single message already handed to the writer is still finished, but
// everything still queued is dropped, so a teardown never starts a new write to a gone client.
// A write error closes the stage and is returned once.
func (st *stage) drain() error {
	var writeErr error
	for {
		m, ok := st.pop()
		if !ok {
			return writeErr
		}
		if err := st.writeFn(m); err != nil {
			st.Close()
			return err
		}
		st.mu.Lock()
		abort := st.abort
		st.mu.Unlock()
		if abort {
			// Close ran during the write; do not start another write, but keep the periodic flush
			// semantics for the message we just delivered.
			_ = st.flushFn()
			return writeErr
		}
		if err := st.flushFn(); err != nil {
			st.Close()
			return err
		}
	}
}

// Close aborts the stage: it wakes every blocked Push or pop and drops the queued messages. A
// message the writer is currently writing is still delivered, but no further write is started.
// It is idempotent.
func (st *stage) Close() {
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return
	}
	st.closed = true
	st.abort = true
	st.msgs = nil
	st.bytes = 0
	st.cond.Broadcast()
	st.mu.Unlock()
}

// CloseAfter stages msgs, then closes the stage in draining (non-aborting) mode so the writer sends
// everything already queued followed by msgs, in order, and exits. It returns false if the stage
// had already been closed (the client is gone), in which case the new messages are dropped.
func (st *stage) CloseAfter(msgs ...protocol.Message) bool {
	st.mu.Lock()
	if st.closed {
		st.mu.Unlock()
		return false
	}
	for _, m := range msgs {
		size := len(m.Body) + 5
		st.msgs = append(st.msgs, stagedMsg{m: m, size: size})
		st.bytes += size
	}
	st.closed = true
	st.cond.Broadcast()
	st.mu.Unlock()
	return true
}

// Len reports the number of queued messages the writer has not popped yet.
func (st *stage) Len() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return len(st.msgs)
}

// Bytes reports the queued wire size in bytes, excluding a message the writer is currently writing.
func (st *stage) Bytes() int {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.bytes
}

// waitEmpty blocks until the queue is empty or the stage is closed. Tests use it to synchronize
// with the writer without sleeping.
func (st *stage) waitEmpty() {
	st.mu.Lock()
	defer st.mu.Unlock()
	for len(st.msgs) > 0 && !st.closed {
		st.cond.Wait()
	}
}
