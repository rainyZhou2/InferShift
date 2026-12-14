package transport

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

type Metrics struct {
	statuses        [6]atomic.Uint64
	active, elapsed atomic.Int64
}

type recorder struct {
	http.ResponseWriter
	code int
}

func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
func (r *recorder) WriteHeader(status int) {
	r.code = status
	r.ResponseWriter.WriteHeader(status)
}

func (m *Metrics) Instrument(handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		m.active.Add(1)
		defer m.active.Add(-1)
		reply := recorder{ResponseWriter: w, code: 200}
		handler.ServeHTTP(&reply, r)
		m.elapsed.Add(time.Since(start).Microseconds())
		m.statuses[reply.code/100].Add(1)
	})
}

func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "infershift_http_in_flight %d\ninfershift_http_microseconds_total %d\n", m.active.Load(), m.elapsed.Load())
	for i := 2; i <= 5; i++ {
		fmt.Fprintf(w, "infershift_http_requests_total{status=\"%dxx\"} %d\n", i, m.statuses[i].Load())
	}
}
