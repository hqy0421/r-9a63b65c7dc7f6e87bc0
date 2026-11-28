package session

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	dto "github.com/prometheus/client_model/go"

	"github.com/sanjeepan23/pgmux/internal/auth"
	"github.com/sanjeepan23/pgmux/internal/config"
	"github.com/sanjeepan23/pgmux/internal/metrics"
	"github.com/sanjeepan23/pgmux/internal/pool"
	"github.com/sanjeepan23/pgmux/internal/protocol"
)

// backpressureCount reads the current value of pgmux_backpressure_total for one label set without
// pulling in a test dependency: the counter can write itself to a Metric protobuf.
func backpressureCount(user, db, reason string) float64 {
	c, err := metrics.BackpressureTotal.GetMetricWithLabelValues(user, db, reason)
	if err != nil {
		return 0
	}
	var m dto.Metric
	if err := c.Write(&m); err != nil {
		return 0
	}
	return m.Counter.GetValue()
}

// fakePostgres is a scripted backend: it completes trust startup and answers each simple Query
// with a RowDescription, one DataRow carrying the connection-local sequence number, CommandComplete
// and ReadyForQuery, and drives extended-protocol Parse/Bind/Describe/Execute/Sync batches.
type fakePostgres struct {
	ln     net.Listener
	mu     sync.Mutex
	total  int
	hold   chan struct{} // non-nil while the server parks each query before answering it
	closed bool
	conns  map[net.Conn]struct{}
}

func newFakePostgres(t *testing.T) *fakePostgres {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakePostgres{ln: ln, conns: map[net.Conn]struct{}{}}
	go f.accept()
	t.Cleanup(f.close)
	return f
}

func (f *fakePostgres) accept() {
	for {
		c, err := f.ln.Accept()
		if err != nil {
			return
		}
		f.mu.Lock()
		if f.closed {
			f.mu.Unlock()
			c.Close()
			return
		}
		f.conns[c] = struct{}{}
		f.mu.Unlock()
		go f.serve(c)
	}
}

func (f *fakePostgres) close() {
	f.mu.Lock()
	f.closed = true
	for c := range f.conns {
		c.Close()
	}
	f.mu.Unlock()
	f.ln.Close()
}

// setHold makes every later query park before its response is produced, so gate slots held for
// queries forwarded while holding cannot be released. The channel is captured per query, so a
// later setHold(nil) lets other sessions run while an already-parked session stays blocked.
func (f *fakePostgres) setHold(ch chan struct{}) {
	f.mu.Lock()
	f.hold = ch
	f.mu.Unlock()
}

func (f *fakePostgres) totalQueries() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.total
}

func (f *fakePostgres) serve(c net.Conn) {
	defer c.Close()
	rd := protocol.NewReader(c, 0)
	wr := protocol.NewWriter(c)
	if _, err := rd.ReadStartup(); err != nil {
		return
	}
	_ = wr.Write(&pgproto3.AuthenticationOk{})
	_ = wr.Write(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{0, 0, 0, 1}})
	_ = wr.WriteRaw(protocol.ReadyForQuery('I'))
	if err := wr.Flush(); err != nil {
		return
	}
	seq := 0
	for {
		m, err := rd.ReadMessage()
		if err != nil {
			return
		}
		switch m.Type {
		case 'X':
			return
		case 'Q':
			f.mu.Lock()
			f.total++
			hold := f.hold
			f.mu.Unlock()
			seq++
			if hold != nil {
				select {
				case <-hold:
				case <-time.After(5 * time.Second):
					return
				}
			}
			_ = wr.Write(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("n"), DataTypeOID: 23}}})
			row := make([]byte, 4)
			binary.BigEndian.PutUint32(row, uint32(seq))
			_ = wr.Write(&pgproto3.DataRow{Values: [][]byte{row}})
			_ = wr.Write(&pgproto3.CommandComplete{CommandTag: []byte(fmt.Sprintf("SELECT %d", seq))})
			_ = wr.WriteRaw(protocol.ReadyForQuery('I'))
			if err := wr.Flush(); err != nil {
				return
			}
		case 'P':
			_ = wr.WriteRaw(protocol.Message{Type: '1'})
		case 'B':
			_ = wr.WriteRaw(protocol.Message{Type: '2'})
		case 'D':
			_ = wr.WriteRaw(protocol.Message{Type: 'n'})
		case 'E':
			_ = wr.Write(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
		case 'S':
			_ = wr.WriteRaw(protocol.ReadyForQuery('I'))
			_ = wr.Flush()
		case 'H':
			_ = wr.Flush()
		}
	}
}

// harness wires a real pool and session server against the fake Postgres over loopback TCP.
type harness struct {
	t   *testing.T
	srv *Server
	ln  net.Listener
}

func newHarness(t *testing.T, f *fakePostgres, pipeline, bufferBytes int) *harness {
	t.Helper()
	host, port, _ := net.SplitHostPort(f.ln.Addr().String())
	p := 0
	for _, ch := range port {
		p = p*10 + int(ch-'0')
	}
	dialer, err := pool.NewDialer(host, p, "disable", "", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.Auth.Method = "trust"
	cfg.Pool.DefaultSize = 4
	cfg.Pool.MaxClientPipeline = pipeline
	cfg.Pool.MaxClientBufferBytes = config.ByteSize(bufferBytes)
	mgr := pool.NewManager(cfg, dialer)
	srv := NewServer(cfg, map[string]*auth.Credential{}, nil, mgr)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.Serve(context.Background(), c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return &harness{t: t, srv: srv, ln: ln}
}

// sessions returns the currently registered sessions.
func (h *harness) sessions() []*Session {
	h.srv.mu.Lock()
	defer h.srv.mu.Unlock()
	out := make([]*Session, 0, len(h.srv.sessions))
	for _, s := range h.srv.sessions {
		out = append(out, s)
	}
	return out
}

// waitFor polls cond until it returns true or the deadline passes.
func (h *harness) waitFor(cond func() bool) bool {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(2 * time.Millisecond)
	}
	return cond()
}

// gateInUse reports the largest number of pipeline slots held by any live session. The throttled
// session always holds a positive count while a passing second session holds none, so the max
// tracks the gated session even while both are registered.
func (h *harness) gateInUse() int {
	list := h.sessions()
	if len(list) == 0 {
		return -1
	}
	max := 0
	for _, s := range list {
		if n := s.gate.InUse(); n > max {
			max = n
		}
	}
	return max
}

// client is a raw protocol-3.0 frontend connected through pgmux.
type client struct {
	t    *testing.T
	conn net.Conn
	rd   *protocol.Reader
	wr   *protocol.Writer
	seq  int
}

func (h *harness) connect() *client {
	h.t.Helper()
	c, err := net.Dial("tcp", h.ln.Addr().String())
	if err != nil {
		h.t.Fatal(err)
	}
	startup := &pgproto3.StartupMessage{ProtocolVersion: protocol.ProtocolVersion30, Parameters: map[string]string{"user": "u", "database": "db"}}
	b, err := startup.Encode(nil)
	if err != nil {
		h.t.Fatal(err)
	}
	if _, err := c.Write(b); err != nil {
		h.t.Fatal(err)
	}
	rd := protocol.NewReader(c, 0)
	cl := &client{t: h.t, conn: c, rd: rd, wr: protocol.NewWriter(c)}
	cl.drainUntilReady()
	return cl
}

func (cl *client) drainUntilReady() {
	for {
		m, err := cl.rd.ReadMessage()
		if err != nil {
			return
		}
		if m.Type == 'Z' {
			return
		}
	}
}

// pipelineQueries sends n simple queries without reading any response.
func (cl *client) pipelineQueries(n int) {
	for i := 0; i < n; i++ {
		cl.seq++
		q := &pgproto3.Query{String: fmt.Sprintf("SELECT %d", cl.seq)}
		b, err := q.Encode(nil)
		if err != nil {
			cl.t.Fatalf("encode query: %v", err)
		}
		if _, err := cl.conn.Write(b); err != nil {
			cl.t.Fatalf("write query: %v", err)
		}
	}
}

// readDataRows reads until it has collected n DataRow values, returned in arrival order.
func (cl *client) readDataRows(n int) []uint32 {
	var out []uint32
	for len(out) < n {
		m, err := cl.rd.ReadMessage()
		if err != nil {
			cl.t.Fatalf("read response: %v", err)
		}
		if m.Type == 'D' && len(m.Body) >= 10 && binary.BigEndian.Uint16(m.Body[0:2]) == 1 {
			out = append(out, binary.BigEndian.Uint32(m.Body[6:10]))
		}
	}
	return out
}

func (cl *client) close() { _ = cl.conn.Close() }

// TestPipelinePreservesReplyOrder sends a burst of simple queries and checks the responses arrive
// in the exact order the queries were sent, even when pipelined across the per-session gate.
func TestPipelinePreservesReplyOrder(t *testing.T) {
	f := newFakePostgres(t)
	h := newHarness(t, f, 8, 1<<20)
	cl := h.connect()
	defer cl.close()

	const n = 30
	cl.pipelineQueries(n)
	got := cl.readDataRows(n)
	if len(got) != n {
		t.Fatalf("got %d rows, want %d", len(got), n)
	}
	// A swallowed parameter-sync SET may have taken the first sequence number on this backend, so
	// only assert the relative order: consecutive queries get consecutive values, never reordered.
	for i := 1; i < len(got); i++ {
		if got[i] != got[i-1]+1 {
			t.Fatalf("row %d = %d, want %d (reply order changed)", i, got[i], got[i-1]+1)
		}
	}
}

// TestPipelineGateBackpressuresClient holds the server so forwarded queries cannot complete, then
// sends more queries than the per-session pipeline limit. The session's gate must stay at its limit
// (the client goroutine parks there) while an independent second session keeps being served.
func TestPipelineGateBackpressuresClient(t *testing.T) {
	f := newFakePostgres(t)
	const limit = 4
	h := newHarness(t, f, limit, 1<<20)

	blocked := h.connect()
	defer blocked.close()
	// Startup and the swallowed parameter sync have completed, so the gate starts empty.
	if !h.waitFor(func() bool { return h.gateInUse() == 0 }) {
		t.Fatalf("gate not idle after startup: %d", h.gateInUse())
	}

	// From now on the server parks each query before answering, so completed slots are never freed.
	hold := make(chan struct{})
	f.setHold(hold)

	// Fill the gate: the first `limit` queries are forwarded and sit waiting on the server.
	blocked.pipelineQueries(limit)
	if !h.waitFor(func() bool { return h.gateInUse() == limit }) {
		t.Fatalf("gate reached %d, want %d (queries were not forwarded under the hold)", h.gateInUse(), limit)
	}

	// A second, independent session must still run: the throttle is per-session, not global.
	f.setHold(nil)
	other := h.connect()
	other.pipelineQueries(3)
	if rows := other.readDataRows(3); len(rows) != 3 {
		t.Fatalf("other session got %d rows, want 3", len(rows))
	}
	other.close()

	// Keep writing on the gated session. Its client goroutine parks on the gate before reading more
	// of its socket, so no further query reaches the server: inUse and the server's view stay fixed.
	// (The socket writes themselves may still fit in kernel buffers; the gate cap is the contract.)
	f.setHold(hold)
	before := f.totalQueries()
	written := make(chan struct{})
	go func() {
		blocked.pipelineQueries(limit * 4)
		close(written)
	}()
	time.Sleep(100 * time.Millisecond)
	if got := h.gateInUse(); got != limit {
		t.Fatalf("gate inUse = %d, want capped at %d (backpressure failed)", got, limit)
	}
	if got := f.totalQueries(); got != before {
		t.Fatalf("server received %d extra queries while gated, want 0", got-before)
	}
	// Parking on the full gate must be observable through the backpressure counter.
	if n := backpressureCount("u", "db", "gate"); n == 0 {
		t.Fatal("pgmux_backpressure_total{reason=\"gate\"} was not incremented while throttled")
	}

	// Release the server: held queries complete, slots free, the parked client drains in order and
	// every forwarded query is answered exactly once.
	f.setHold(nil)
	close(hold)
	select {
	case <-written:
	case <-time.After(3 * time.Second):
		t.Fatal("blocked client did not drain after the server resumed")
	}
	total := limit + limit*4
	got := blocked.readDataRows(total)
	if len(got) != total {
		t.Fatalf("got %d rows, want %d", len(got), total)
	}
	for i := 1; i < len(got); i++ {
		if got[i] != got[i-1]+1 {
			t.Fatalf("row %d = %d, want %d (order changed under backpressure)", i, got[i], got[i-1]+1)
		}
	}
}

// TestPipelineGateReleasesOnDisconnect closes a client while its session is parked on the gate, and
// asserts the session tears down cleanly and the dirty backend is discarded rather than reused.
func TestPipelineGateReleasesOnDisconnect(t *testing.T) {
	f := newFakePostgres(t)
	const limit = 2
	h := newHarness(t, f, limit, 1<<20)
	hold := make(chan struct{})

	cl := h.connect()
	if !h.waitFor(func() bool { return h.gateInUse() == 0 }) {
		t.Fatalf("gate not idle after startup: %d", h.gateInUse())
	}
	f.setHold(hold)
	cl.pipelineQueries(limit)
	if !h.waitFor(func() bool { return h.gateInUse() == limit }) {
		t.Fatalf("gate reached %d, want %d", h.gateInUse(), limit)
	}

	// Disconnect while the two queries are held on the server; the session must tear down cleanly.
	cl.close()
	f.setHold(nil)
	close(hold)
	if !h.waitFor(func() bool { return len(h.sessions()) == 0 }) {
		t.Fatalf("session leaked after disconnect: %d live", len(h.sessions()))
	}

	// A new client must still be served from the pool after the dirty one was discarded.
	other := h.connect()
	defer other.close()
	other.pipelineQueries(1)
	if rows := other.readDataRows(1); len(rows) != 1 {
		t.Fatalf("new session got %d rows after disconnect, want 1", len(rows))
	}
}
