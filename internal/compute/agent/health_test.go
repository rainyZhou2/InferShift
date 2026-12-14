package agent

import (
	"net/http/httptest"
	"testing"
	"time"
)

func TestAgentHealthDistinguishesFailuresFromStalledLoop(t *testing.T) {
	var a Agent
	probe := func(path string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		a.Health(w, httptest.NewRequest("GET", path, nil))
		if w.Code != want {
			t.Fatal(path, w.Code, want)
		}
	}
	probe("/startup", 503)
	probe("/ready", 503)
	a.progress.Store(time.Now().Unix())
	probe("/startup", 200)
	probe("/live", 200)
	probe("/ready", 503)
	a.success.Store(time.Now().Unix())
	probe("/ready", 200)
	a.success.Store(time.Now().Unix() - 70)
	probe("/ready", 503)
	probe("/live", 200)
	a.progress.Store(time.Now().Unix() - 90)
	probe("/live", 503)
	probe("/other", 404)
}
