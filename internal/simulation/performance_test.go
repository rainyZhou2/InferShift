package simulation

import (
	"infershift/internal/testutil"
	"testing"
)

func TestProfileReplaysCacheEvictionAndFabricCost(t *testing.T) {
	b, _ := testutil.Fixture(t)
	x := experiment(b)
	x.Failure = "power-c"
	x.DownSec = 30
	x.FailureSec = 0
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 300, 2, 0}, {1000, 300, 2, 0}, {2000, 300, 2, 0}, {3000, 300, 2, 0}}
	for _, s := range []string{"a", "a", "b", "a"} {
		x.Contexts = append(x.Contexts, ContextCost{Prefix: s, SharedTokens: 128, MediaTokens: 50, MediaBytes: 3000})
	}
	h := Hardware{Pool: "chat-b", GPU: "accel", GPUs: 4, MemoryMiB: 2048, ParametersM: 20, WeightBits: 8, TP: 2, PP: 1, KVBytesPerToken: 1024, PageTokens: 16, LinkMBps: 1000}
	h.Performance = &Surface{DP: 2, EP: 2, Experts: 8, ActiveExperts: 2, CollectiveBytes: 1000000, NVLinkMBps: 1000, RDMAMBps: 500, CacheTokens: 128, CacheTTLMS: 4000, Points: []Knot{{Batch: 128, Context: 512, PrefillPerStep: 128, TPOTMS: 75, TTFTMS: 500}}}
	x.Hardware = []Hardware{h}
	r, err := Compare(t.Context(), b, x, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := r.Runs[0]
	if m.Delivered != 4 || m.TPOT99 < 75 || m.TTFT99 < 500 || m.ReusedTokens != 128 || m.PrefillTokens != 1072 || m.Evictions != 2 || m.MediaTokens != 200 || m.CollectiveBytes == 0 || r.Runs[1].ReusedTokens != 0 {
		t.Fatalf("%+v", m)
	}
	x.Contexts[0].SharedTokens = 251
	if x.Validate(b) == nil {
		t.Fatal("sharing media as text")
	}
	x.Contexts[0].SharedTokens = 128
	h.Performance.Points[0].Context = 299
	if _, e := Compare(t.Context(), b, x, nil); e == nil {
		t.Fatal("unmeasured context extrapolation")
	}
	h.Performance.Points[0].Context = 512
	h.Performance.DP = 1
	if x.Validate(b) == nil {
		t.Fatal("topology mismatch")
	}
}

func TestProfileReservesResidentPagesBeforeBatchAdmission(t *testing.T) {
	h := Hardware{Pool: "pool", GPU: "a", GPUs: 2, TP: 1, PP: 1, MemoryMiB: 1, PageTokens: 16, KVBytesPerToken: 1024, Performance: &Surface{CacheTokens: 17}}
	var r route
	r.configure(h)
	if r.replicaFree[0] != 1048576-32768 || r.memory != 2*(1048576-32768) {
		t.Fatal("cache capacity double-counted", r.memory)
	}
	p := h.Performance
	p.DP = 2
	p.EP = 1
	p.Experts = 1
	p.ActiveExperts = 1
	p.CacheTokens = 4096
	p.CacheTTLMS = 40
	p.NVLinkMBps = 1
	p.RDMAMBps = 1
	p.Points = []Knot{{1, 16, 2, 1, 1}}
	if h.covers(Experiment{MaxBatch: 1}, []Arrival{{Input: 1}}) {
		t.Fatal("impossible cache accepted")
	}
}
