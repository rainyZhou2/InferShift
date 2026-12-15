package transport

import (
	"fmt"
	"math"
	"net/http"
	"runtime/metrics"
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
	writeRuntime(w)
	for i := 2; i <= 5; i++ {
		fmt.Fprintf(w, "infershift_http_requests_total{status=\"%dxx\"} %d\n", i, m.statuses[i].Load())
	}
}

// Collect only on a scrape. Keep samples request-local for concurrent probes.
func writeRuntime(w http.ResponseWriter) {
	s := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
		{Name: "/sched/latencies:seconds"},
		{Name: "/sched/goroutines:goroutines"},
	}
	metrics.Read(s)
	h := s[3].Value.Float64Histogram()
	var total, seen uint64
	for _, n := range h.Counts {
		total += n
	}
	var p99 float64
	for i, n := range h.Counts {
		seen += n
		if total > 0 && seen >= total-total/100 {
			p99 = h.Buckets[i+1]
			if math.IsInf(p99, 1) {
				p99 = h.Buckets[i]
			}
			break
		}
	}
	fmt.Fprintf(w, "infershift_runtime_heap_bytes %d\ninfershift_runtime_gc_cycles_total %d\ninfershift_runtime_gc_cpu_seconds_total %g\ninfershift_runtime_sched_p99_seconds %g\ninfershift_runtime_goroutines %d\n",
		s[0].Value.Uint64(), s[1].Value.Uint64(), s[2].Value.Float64(), p99, s[4].Value.Uint64())
}
