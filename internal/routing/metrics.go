package routing

import (
	"fmt"
	"net/http"
	"sync/atomic"
)

type counters struct{ finished, held, rejected, waitMS atomic.Int64 }

func (p *Plane) Metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "infershift_router_queue_depth %d\ninfershift_router_wait_milliseconds_total %d\ninfershift_router_finished_total %d\ninfershift_router_hold_total %d\ninfershift_router_errors_total %d\n", p.queue.depth(), p.counters.waitMS.Load(), p.counters.finished.Load(), p.counters.held.Load(), p.counters.rejected.Load())
}
