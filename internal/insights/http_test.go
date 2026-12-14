package insights

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"infershift/internal/model"
	"infershift/internal/platform"
)

func TestAuthenticatedRoutesRejectInvalidKeysAndVersions(t *testing.T) {
	s, a, x := fixture(t)
	mux := http.NewServeMux()
	Register(mux, s)
	call := func(method, path, key, etag string, body any, want int) string {
		t.Helper()
		r := httptest.NewRequest(method, "/v1/insights/"+path, bytes.NewReader(model.Canonical(body)))
		r.Header.Set("Content-Type", "application/json")
		if key != "" {
			r.Header.Set("Idempotency-Key", key)
		}
		if etag != "" {
			r.Header.Set("If-Match", etag)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, platform.With(r, a, false))
		if w.Code != want {
			t.Fatalf("on %s wanted %d, got %d %s", path, want, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	call("POST", "jobs", "invalid", "", x, 400)
	call("POST", "jobs", x.RequestID, "", x, 202)
	stop := Cancel{RequestID: "stop", Version: 1}
	call("POST", "jobs/job1/cancel", stop.RequestID, "", stop, 412)
	call("POST", "jobs/job1/cancel", stop.RequestID, "\"1\"", stop, 200)
	if !strings.Contains(call("GET", "jobs/job1", "", "", nil, 200), "CANCELLED") {
		t.Error("lost cancellation")
	}
	call("GET", "jobs/bad%2Fpath", "", "", nil, 400)
	c := cluster()
	c.History = measurements()[:1]
	archiveSeries(t, s, a, c)
	call("GET", "history?cluster=east&hours=1", "", "", nil, 200)
	call("GET", "history?cluster=east&hours=10000", "", "", nil, 400)
	call("GET", "forecast?horizon=60", "", "", nil, 200)
	call("GET", "costs?days=1", "", "", nil, 200)
	export := call("GET", "export", "", "", nil, 200)
	if !strings.Contains(export, "infershift_cluster_rps") || !strings.Contains(export, "cluster=\"east\"") {
		t.Fatal(export)
	}
	a.Role = "observer"
	call("POST", "jobs", x.RequestID, "", x, 403)
	call("GET", "costs", "", "", nil, 403)
	a.Role = "auditor"
	call("GET", "jobs", "", "", nil, 200)
	call("POST", "rates", "rate", "\"0\"", RateChange{RequestID: "rate", Cluster: "east", MicrosPerGPUHour: 5000}, 403)
}
