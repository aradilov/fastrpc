package fastrpc

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/valyala/fastrpc/tlv"
)

// BenchmarkClientDoDeadlineParallel measures DoDeadline round trips from many
// goroutines over one client, the path the Close guard sits on.
func BenchmarkClientDoDeadlineParallel(b *testing.B) {
	serverStop, c := newTestServerClient(testEchoHandler)
	defer serverStop()
	defer c.Close()

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		var req tlv.Request
		var resp tlv.Response
		req.SwapValue([]byte("x"))
		for pb.Next() {
			if err := c.DoDeadline(&req, &resp, time.Now().Add(5*time.Second)); err != nil {
				b.Errorf("DoDeadline: %v", err)
				return
			}
		}
	})
}

// BenchmarkClientSendNowaitParallel measures SendNowait from many goroutines
// over one client. A full queue refuses requests: refused/op reports how
// many, since a refusal is cheaper than a send.
func BenchmarkClientSendNowaitParallel(b *testing.B) {
	serverStop, c := newTestServerClient(func(ctxv HandlerCtx) HandlerCtx { return ctxv })
	defer serverStop()
	defer c.Close()

	reqPool := sync.Pool{New: func() any {
		var req tlv.Request
		req.SwapValue([]byte("x"))
		return &req
	}}
	release := func(req RequestWriter) { reqPool.Put(req) }

	var refused atomic.Int64
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if !c.SendNowait(reqPool.Get().(*tlv.Request), release) {
				refused.Add(1)
			}
		}
	})
	b.ReportMetric(float64(refused.Load())/float64(b.N), "refused/op")
}
