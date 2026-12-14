package simulation

import (
	"infershift/internal/testutil"
	"testing"
)

func TestPrefixValidityAtFirstConsumption(t *testing.T) {
	for _, tc := range []struct {
		name                                           string
		rtt, ttl, cancel, lost, wantReuse, wantPrefill int64
	}{
		{"expires before RTT", 1500, 1, 0, 0, 0, 1000},
		{"expires on wire", 950, 1, 0, 0, 0, 1000},
		{"cancelled on wire", 1000, 10, 500, 0, 0, 0},
		{"evicted during transit", 1500, 10, 0, 1, 0, 1000},
		{"cache outage ended before consumption", 2500, 10, 0, 1, 0, 1000},
		{"valid", 100, 1, 0, 0, 800, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, _ := testutil.Fixture(t)
			b.Snapshot.Pools[0].Prefix["chat"][0].Until = b.Snapshot.AsOf + tc.ttl
			x := experiment(b)
			x.Failure, x.FailureSec, x.DownSec = "power-c", 0, 30
			x.RPS = 1
			x.Trace = []Arrival{{0, 1000, 1, tc.cancel}}
			x.Workload = "trace"
			if tc.lost > 0 {
				x.Faults = []Fault{{"kv-b", tc.lost, 1}}
			}
			x.Hardware = []Hardware{{Pool: "chat-b", GPU: "accel", GPUs: 8, MemoryMiB: 1000, ParametersM: 1000, WeightBits: 8, TP: 2, PP: 2, KVBytesPerToken: 1024, PageTokens: 16, RTTMS: tc.rtt, LinkMBps: 120}}
			got, err := Compare(t.Context(), b, x, nil)
			if err != nil {
				t.Fatal(err)
			}
			m := got.Runs[0]
			if m.ReusedTokens != tc.wantReuse || m.PrefillTokens != tc.wantPrefill || m.Cancelled+m.Delivered != 1 {
				t.Fatal(m)
			}
		})
	}
}
