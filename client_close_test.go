package fastrpc

import (
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valyala/fastrpc/tlv"
)

func TestClientCloseBeforeUse(t *testing.T) {
	before := clientGoroutines()
	c := &Client{NewResponse: newTestResponse}

	closeWithin(t, c)

	requireClosed(t, c)
	var req tlv.Request
	released := false
	if c.SendNowait(&req, func(RequestWriter) { released = true }) {
		t.Fatal("SendNowait after Close was accepted")
	}
	if !released {
		t.Fatal("SendNowait refused after Close without calling releaseReq")
	}
	if n := clientGoroutines(); n > before {
		t.Fatalf("%d client goroutines, %d before: a closed client started some", n, before)
	}
}

// Close lets a request already sent finish, then stops the client's goroutines.
func TestClientCloseWaitsForPending(t *testing.T) {
	before := clientGoroutines()

	entered := make(chan struct{})
	release := make(chan struct{})
	serverStop, c := newTestServerClient(func(ctxv HandlerCtx) HandlerCtx {
		close(entered)
		<-release
		return testEchoHandler(ctxv)
	})
	defer serverStop()

	doneCh := make(chan error, 1)
	var resp tlv.Response
	go func() {
		var req tlv.Request
		req.SwapValue([]byte("pending"))
		doneCh <- c.DoDeadline(&req, &resp, time.Now().Add(5*time.Second))
	}()
	<-entered

	closeCh := make(chan error, 1)
	go func() { closeCh <- c.Close() }()

	select {
	case err := <-closeCh:
		t.Fatalf("Close returned %v while a request was pending", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	if err := <-doneCh; err != nil {
		t.Fatalf("pending request: %s", err)
	}
	if string(resp.Value()) != "pending" {
		t.Fatalf("pending request got %q", resp.Value())
	}

	select {
	case err := <-closeCh:
		if err != nil {
			t.Fatalf("Close: %s", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return after the pending request was answered")
	}

	requireClosed(t, c)
	closeWithin(t, c)
	if n := waitClientGoroutines(before); n > before {
		t.Fatalf("%d client goroutines after Close, %d before", n, before)
	}
}

// A request sent with SendNowait sits in the write buffer until MaxBatchDelay;
// Close writes it out rather than dropping it.
func TestClientCloseFlushesSendNowait(t *testing.T) {
	calls := make(chan string, 1)
	serverStop, c := newTestServerClient(func(ctxv HandlerCtx) HandlerCtx {
		ctx := ctxv.(*tlv.RequestCtx)
		calls <- string(ctx.Request.Value())
		return ctx
	})
	defer serverStop()
	c.MaxBatchDelay = time.Hour

	var req tlv.Request
	req.SwapValue([]byte("nowait"))
	if !c.SendNowait(&req, nil) {
		t.Fatal("SendNowait refused")
	}
	closeWithin(t, c)

	select {
	case got := <-calls:
		if got != "nowait" {
			t.Fatalf("server got %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the SendNowait request never reached the server")
	}
}

// A panic while enqueueing (here NewResponse is missing) must not leave
// Close waiting for the call forever.
func TestClientCloseAfterPanic(t *testing.T) {
	c := &Client{}
	func() {
		defer func() { _ = recover() }()
		var req tlv.Request
		var resp tlv.Response
		_ = c.DoDeadline(&req, &resp, time.Now().Add(time.Second))
	}()
	closeWithin(t, c)
}

// A server that stopped reading cannot hold Close: the final write gives up
// after WriteTimeout, or closeWriteTimeout when it is not set.
func TestClientCloseServerNotReading(t *testing.T) {
	defer func(d time.Duration) { closeWriteTimeout = d }(closeWriteTimeout)
	closeWriteTimeout = 100 * time.Millisecond

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	handshaken := make(chan net.Conn, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		_ = conn.(*net.TCPConn).SetReadBuffer(4096)
		// answer the handshake, then read nothing
		if _, _, err := newBufioConn(&handshakeConfig{conn: conn, isServer: true}); err != nil {
			conn.Close()
			return
		}
		handshaken <- conn
	}()

	c := &Client{
		Addr:         ln.Addr().String(),
		NewResponse:  newTestResponse,
		CompressType: CompressNone,
		Dial: func(addr string) (net.Conn, error) {
			conn, err := net.Dial("tcp", addr)
			if err == nil {
				_ = conn.(*net.TCPConn).SetWriteBuffer(4096)
			}
			return conn, err
		},
	}
	// far more than the small socket buffers hold, in one request: the
	// writer is stuck in it with nothing else queued
	var req tlv.Request
	req.SwapValue(make([]byte, 1<<20-64))
	if !c.SendNowait(&req, nil) {
		t.Fatal("SendNowait refused")
	}
	select {
	case conn := <-handshaken:
		defer conn.Close()
	case <-time.After(5 * time.Second):
		t.Fatal("no connection")
	}
	for i := 0; len(c.pendingRequests) > 0; i++ {
		if i > 500 {
			t.Fatal("the writer never took the request")
		}
		time.Sleep(10 * time.Millisecond)
	}

	errCh := make(chan error, 1)
	go func() { errCh <- c.Close() }()
	select {
	case <-errCh:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}
}

// A request evicted by PrioritizeNewRequests is released once the SendNowait
// that evicted it no longer counts as enqueueing: its releaseReq may call the
// client, Close included, which waits for that count to drop.
func TestClientEvictionReleasesUncounted(t *testing.T) {
	dialing := make(chan struct{}, 1)
	gate := make(chan struct{})
	defer close(gate)
	c := &Client{
		NewResponse:           newTestResponse,
		MaxPendingRequests:    1,
		PrioritizeNewRequests: true,
		Dial: func(string) (net.Conn, error) {
			dialing <- struct{}{}
			<-gate
			return nil, io.EOF
		},
	}

	evicted := make(chan bool, 2)
	release := func(RequestWriter) {
		evicted <- c.nowaitEnqueuing.Load() == 0
	}

	var a, b tlv.Request
	if !c.SendNowait(&a, release) {
		t.Fatal("first SendNowait refused")
	}
	// the worker has put the first request back and waits in Dial: the
	// queue is full
	<-dialing
	if !c.SendNowait(&b, release) {
		t.Fatal("second SendNowait refused")
	}

	select {
	case free := <-evicted:
		if !free {
			t.Fatal("releaseReq of an evicted request ran while its evictor still counted as enqueueing")
		}
	case <-time.After(time.Second):
		t.Fatal("no request was evicted")
	}
}

// TestClientCloseRacesRequests closes clients while many goroutines send
// with DoDeadline and SendNowait, some before the client has started. No
// request may slip past Close: each DoDeadline returns, nil or
// ErrClientClosed, each SendNowait's releaseReq is called, and no client
// goroutine is left running.
func TestClientCloseRacesRequests(t *testing.T) {
	before := clientGoroutines()
	serverStop, ln := newTestServer(testEchoHandler)
	defer serverStop()

	const senders = 8
	for iter := 0; iter < 30; iter++ {
		c := newTestClient(ln)
		var (
			sent, released atomic.Int64
			stop           = make(chan struct{})
			wg             sync.WaitGroup
			errMu          sync.Mutex
			badErr         error
		)
		release := func(RequestWriter) { released.Add(1) }
		for g := 0; g < senders; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					if (g+i)%2 == 0 {
						sent.Add(1)
						// a fresh request: req may not be reused until released
						c.SendNowait(&tlv.Request{}, release)
						continue
					}
					var req tlv.Request
					var resp tlv.Response
					req.SwapValue([]byte("x"))
					err := c.DoDeadline(&req, &resp, time.Now().Add(5*time.Second))
					if err != nil && err != ErrClientClosed {
						errMu.Lock()
						badErr = err
						errMu.Unlock()
					}
				}
			}(g)
		}

		// iteration 0 closes before any request can start the client
		time.Sleep(time.Duration(iter%5) * time.Millisecond)
		closeWithin(t, c)
		requireClosed(t, c)
		close(stop)

		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatalf("iteration %d: a request was left waiting after Close", iter)
		}
		if badErr != nil {
			t.Fatalf("iteration %d: DoDeadline: %v", iter, badErr)
		}
		if s, r := sent.Load(), released.Load(); s != r {
			t.Fatalf("iteration %d: %d SendNowait calls, %d released", iter, s, r)
		}
	}

	if n := waitClientGoroutines(before); n > before {
		t.Fatalf("%d client goroutines after Close, %d before", n, before)
	}
}

// closeWithin closes c and fails the test if Close does not return in time.
func closeWithin(t *testing.T, c *Client) {
	t.Helper()
	errCh := make(chan error, 1)
	go func() { errCh <- c.Close() }()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Close: %s", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}
}

// requireClosed checks that a request on c is refused with ErrClientClosed.
// A closed client that took the request would leave it waiting forever, as
// nothing serves it any more, so the wait is bounded.
func requireClosed(t *testing.T, c *Client) {
	t.Helper()
	errCh := make(chan error, 1)
	go func() {
		var req tlv.Request
		var resp tlv.Response
		errCh <- c.DoDeadline(&req, &resp, time.Now().Add(time.Second))
	}()
	select {
	case err := <-errCh:
		if err != ErrClientClosed {
			t.Fatalf("DoDeadline after Close = %v, want %v", err, ErrClientClosed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("DoDeadline after Close never returned")
	}
}

// waitClientGoroutines waits a little for the count to drop to want: a
// goroutine is still listed for a moment after it has signalled it is done.
func waitClientGoroutines(want int) int {
	deadline := time.Now().Add(time.Second)
	n := clientGoroutines()
	for n > want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
		n = clientGoroutines()
	}
	return n
}

// clientGoroutines counts the running goroutines of every Client in the
// process; clients other tests leave open keep theirs, so compare counts.
func clientGoroutines() int {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	count := 0
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "fastrpc.(*Client)") {
			count++
		}
	}
	return count
}
