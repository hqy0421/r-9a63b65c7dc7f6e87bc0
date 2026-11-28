package session

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sanjeepan23/pgmux/internal/protocol"
)

// recordingWriter collects what the stage writer emits. A nil gate makes every write immediate;
// a closed gate models a slow client that is not currently reading, so writes block until opened.
type recordingWriter struct {
	mu      sync.Mutex
	msgs    []protocol.Message
	err     error
	gate    chan struct{}
	flushed int
}

func (w *recordingWriter) write(m protocol.Message) error {
	if w.gate != nil {
		<-w.gate
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	w.msgs = append(w.msgs, m)
	return nil
}

func (w *recordingWriter) flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.flushed++
	return w.err
}

func (w *recordingWriter) snapshot() []protocol.Message {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]protocol.Message, len(w.msgs))
	copy(out, w.msgs)
	return out
}

func msg(b byte) protocol.Message { return protocol.Message{Type: b, Body: []byte{1, 2, 3}} }

func TestStagePreservesOrder(t *testing.T) {
	rw := &recordingWriter{}
	st := newStage(1<<20, rw.write, rw.flush)
	done := make(chan struct{})
	go func() { _ = st.drain(); close(done) }()

	want := []byte{'A', 'B', 'C', 'D'}
	for _, b := range want {
		if !st.Push(msg(b)) {
			t.Fatal("Push failed on an open stage")
		}
	}
	st.waitEmpty()
	st.Close()
	<-done

	got := rw.snapshot()
	if len(got) != len(want) {
		t.Fatalf("got %d messages, want %d", len(got), len(want))
	}
	for i, b := range want {
		if got[i].Type != b {
			t.Fatalf("message %d = %q, want %q", i, got[i].Type, b)
		}
	}
}

func TestStageAppliesByteBackpressure(t *testing.T) {
	// The writer blocks on every write while the gate is shut, so the stage fills to its byte
	// limit and a further Push blocks: this is the backpressure a slow client must trigger.
	gate := make(chan struct{})
	rw := &recordingWriter{gate: gate}
	st := newStage(16, rw.write, rw.flush) // each message is 8 bytes (3-byte body + 5-byte header)
	done := make(chan struct{})
	go func() { _ = st.drain(); close(done) }()

	// The first message is dequeued by the writer and blocks inside write; the stage then holds
	// two more before reaching its 16-byte limit.
	if !st.Push(msg('A')) {
		t.Fatal("first Push failed")
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && st.Len() != 0 {
		time.Sleep(time.Millisecond)
	}
	if !st.Push(msg('B')) || !st.Push(msg('C')) {
		t.Fatal("refill pushes failed")
	}
	if st.Bytes() != 16 || st.Len() != 2 {
		t.Fatalf("stage size = %d bytes / %d msgs, want 16/2", st.Bytes(), st.Len())
	}

	blocked := make(chan struct{})
	go func() {
		st.Push(msg('D'))
		close(blocked)
	}()
	select {
	case <-blocked:
		t.Fatal("Push did not block when the byte limit was reached")
	case <-time.After(30 * time.Millisecond):
	}

	// Unblock the slow client and leave the gate open so the remaining writes all proceed.
	close(gate)
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("blocked Push was not unblocked when the client drained")
	}
	// Wait for the writer to deliver every accepted message before tearing down.
	st.waitEmpty()
	st.Close()
	<-done
	got := rw.snapshot()
	if len(got) != 4 {
		t.Fatalf("got %d messages, want 4", len(got))
	}
	for i, b := range []byte{'A', 'B', 'C', 'D'} {
		if got[i].Type != b {
			t.Fatalf("message %d = %q, want %q (order changed under backpressure)", i, got[i].Type, b)
		}
	}
}

// TestStageCloseDropsQueuedMessages covers teardown while a slow client is stuck: Close aborts the
// stage, so the in-flight message is still finished but everything still queued is dropped and no
// new write to the gone client is started.
func TestStageCloseDropsQueuedMessages(t *testing.T) {
	gate := make(chan struct{})
	rw := &recordingWriter{gate: gate}
	st := newStage(1<<20, rw.write, rw.flush)
	done := make(chan struct{})
	go func() { _ = st.drain(); close(done) }()

	st.Push(msg('A')) // writer pops it and blocks inside write
	st.Push(msg('B')) // stays queued
	st.Push(msg('C'))
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && st.Len() != 2 {
		time.Sleep(time.Millisecond)
	}
	st.Close()
	close(gate) // let the in-flight write finish
	<-done      // the writer must exit without delivering B or C

	got := rw.snapshot()
	if len(got) != 1 || got[0].Type != 'A' {
		t.Fatalf("Close must finish the in-flight message and drop the rest, got %+v", got)
	}
	if st.Push(msg('D')) {
		t.Fatal("Push succeeded after Close")
	}
}

func TestStageOversizeMessageAccepted(t *testing.T) {
	rw := &recordingWriter{}
	st := newStage(4, rw.write, rw.flush) // smaller than one message
	done := make(chan struct{})
	go func() { _ = st.drain(); close(done) }()
	if !st.Push(msg('Z')) {
		t.Fatal("a single oversize message must still be accepted, or the session deadlocks")
	}
	st.waitEmpty()
	st.Close()
	<-done
	if got := rw.snapshot(); len(got) != 1 || got[0].Type != 'Z' {
		t.Fatalf("oversize message was not delivered: %+v", got)
	}
}

func TestStageWriteErrorClosesAndReports(t *testing.T) {
	rw := &recordingWriter{err: errors.New("broken pipe")}
	st := newStage(1<<20, rw.write, rw.flush)
	errCh := make(chan error, 1)
	go func() { errCh <- st.drain() }()
	st.Push(msg('E'))
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("drain returned nil after a write error")
		}
	case <-time.After(time.Second):
		t.Fatal("drain did not return after a write error")
	}
	if st.Push(msg('X')) {
		t.Fatal("Push succeeded after the stage closed on a write error")
	}
}

func TestStageCloseAfterDrainsInOrder(t *testing.T) {
	rw := &recordingWriter{}
	st := newStage(1<<20, rw.write, rw.flush)
	done := make(chan struct{})
	go func() { _ = st.drain(); close(done) }()
	st.Push(msg('A'))
	if !st.CloseAfter(msg('B'), msg('C')) {
		t.Fatal("CloseAfter failed on an open stage")
	}
	<-done
	got := rw.snapshot()
	if len(got) != 3 || got[0].Type != 'A' || got[1].Type != 'B' || got[2].Type != 'C' {
		t.Fatalf("CloseAfter did not preserve order: %+v", got)
	}
}

// TestStageOnWaitFiresOncePerBlockingPush checks the backpressure hook fires when a Push first
// blocks on the byte limit, but not for pushes that fit immediately.
func TestStageOnWaitFiresOncePerBlockingPush(t *testing.T) {
	gate := make(chan struct{})
	rw := &recordingWriter{gate: gate}
	var waits atomic.Int32
	st := newStage(16, rw.write, rw.flush) // each message is 8 bytes on the wire
	st.onWait = func() { waits.Add(1) }
	done := make(chan struct{})
	go func() { _ = st.drain(); close(done) }()

	st.Push(msg('A')) // writer pops it and blocks; no byte-limit wait yet
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && st.Len() != 0 {
		time.Sleep(time.Millisecond)
	}
	st.Push(msg('B'))
	st.Push(msg('C')) // fills the 16-byte buffer
	if waits.Load() != 0 {
		t.Fatalf("onWait fired for non-blocking pushes: %d", waits.Load())
	}
	blocked := make(chan struct{})
	go func() { st.Push(msg('D')); close(blocked) }()
	select {
	case <-blocked:
		t.Fatal("Push did not block when the byte limit was reached")
	case <-time.After(30 * time.Millisecond):
	}
	if waits.Load() == 0 {
		t.Fatal("onWait did not fire when Push blocked on the byte limit")
	}

	close(gate)
	select {
	case <-blocked:
	case <-time.After(time.Second):
		t.Fatal("blocked Push never completed after draining")
	}
	st.waitEmpty()
	st.Close()
	<-done
}
