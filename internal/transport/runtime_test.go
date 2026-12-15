package transport

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestProbeRuntimeCounters(t *testing.T) {
	w := httptest.NewRecorder()
	new(Metrics).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	for _, name := range []string{"heap_bytes", "gc_cycles_total", "gc_cpu_seconds_total", "sched_p99_seconds", "goroutines"} {
		if !strings.Contains(w.Body.String(), "infershift_runtime_"+name+" ") {
			t.Fatalf("missing %s", name)
		}
	}
}
