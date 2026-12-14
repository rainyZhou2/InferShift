package edge

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/testutil"
)

func scaleProjection() (Config, control.Distribution) {
	cfg := upstreamConfig()
	cfg.Anchor = "gw-0"
	v := projection(100)
	v.Limits = nil
	for i := range 2000 {
		ingress := fmt.Sprintf("gw-%d", i%100)
		cfg.Sites[ingress] = "https://" + ingress + ".test"
		class := "chat"
		if i%9 == 0 {
			class = "other"
		}
		v.Limits = append(v.Limits, model.Limit{Ingress: ingress, Pool: fmt.Sprintf("p-%d", i), Class: class, RPS: int64(1 + i%4), InFlight: 3, Bottleneck: "KV"})
	}
	return cfg, v
}

func TestLargeUpstreamRefreshAndStableWeightedSteering(t *testing.T) {
	cfg, v := scaleProjection()
	raw := model.Canonical(v)
	api := round(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(raw))}, nil
	})
	var sent []string
	e, err := New(cfg, &testutil.Memory{}, round(func(r *http.Request) (*http.Response, error) {
		sent = append(sent, r.URL.Host)
		return nil, io.ErrUnexpectedEOF
	}), func() time.Time { return time.Unix(100, 0) })
	if err != nil {
		t.Fatal(err)
	}
	if err := e.Refresh(t.Context(), api, "token"); err != nil || !e.Ready() {
		t.Fatal(err)
	}
	// Fixed request IDs retain the original cumulative RPS order, even when
	// other traffic classes are interleaved between two entries for a site.
	for i, want := range []string{"gw-59.test", "gw-85.test", "gw-90.test", "gw-53.test"} {
		id := fmt.Sprintf("request-%d", i)
		if w := post(e, id, "{}", nil); w.Code != 502 || len(sent) != i+1 || sent[i] != want {
			t.Fatal("wrong region", want, sent, w.Code)
		}
	}
	v.Limits[len(v.Limits)-1].Ingress = "unbound"
	raw = model.Canonical(v)
	if err := e.Refresh(t.Context(), api, "token"); err == nil || e.Ready() {
		t.Fatal("partial group still live")
	}
}

func BenchmarkUpstreamSelection2000(b *testing.B) {
	cfg, v := scaleProjection()
	e, err := New(cfg, &testutil.Memory{}, round(nil), func() time.Time { return time.Unix(100, 0) })
	if err != nil {
		b.Fatal(err)
	}
	if err := e.Install(v); err != nil {
		b.Fatal(err)
	}
	view := e.active()
	linear := func(seed uint64) string {
		var total int64
		for _, l := range view.Limits {
			if l.Class == cfg.Class {
				total += l.RPS
			}
		}
		bucket := int64(seed % uint64(total))
		for _, l := range view.Limits {
			if l.Class == cfg.Class {
				bucket -= l.RPS
				if bucket < 0 {
					return l.Ingress
				}
			}
		}
		return ""
	}
	for _, run := range []struct {
		name          string
		selectIngress func(uint64) string
	}{{"linear", linear}, {"indexed", view.destination}} {
		b.Run(run.name, func(b *testing.B) {
			var seed uint64
			var hist [2001]int
			b.ReportAllocs()
			for b.Loop() {
				seed += 0x9e3779b97f4a7c15
				start := time.Now()
				if run.selectIngress(seed) == "" {
					b.Fatal("no ingress")
				}
				hist[min(2000, (time.Since(start).Nanoseconds()+49)/50)]++
			}
			for _, p := range []int{95, 99} {
				rank := (b.N*p + 99) / 100
				for i, n := range hist {
					rank -= n
					if rank <= 0 {
						b.ReportMetric(float64(i*50), fmt.Sprintf("p%d-ns", p))
						break
					}
				}
			}
		})
	}
}
