package simulation

import (
	"testing"

	"infershift/internal/testutil"
)

func TestHandoffHoldsBothReplicasAndAccountsOnlyTransmittedBytes(t *testing.T) {
	b, _ := testutil.Fixture(t)
	x := experiment(b)
	x.Failure, x.FailureSec, x.DownSec = "power-c", 0, 30
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 1000, 1, 0}}
	x.Hardware = []Hardware{{Pool: "chat-b", GPU: "accel", GPUs: 4, MemoryMiB: 1000, ParametersM: 1000, WeightBits: 8, TP: 2, PP: 1, KVBytesPerToken: 1024, PageTokens: 16, RTTMS: 10, LinkMBps: 100, Split: &Split{PrefillGPUs: 2, HandoffMS: 250}}}
	got, err := Compare(t.Context(), b, x, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := got.Runs[0]
	if m.PeakKV != 2064384 || m.HandoffBytes != 1032192 || m.Handoffs != 1 || m.Delivered != 1 || m.TTFT99 < 510 || m.Series[len(m.Series)-1].KVBytes != 0 {
		t.Fatal(m)
	}
	x.Trace[0].CancelMS = 160
	got, err = Compare(t.Context(), b, x, nil)
	if err != nil {
		t.Fatal(err)
	}
	m = got.Runs[0]
	if m.Cancelled != 1 || m.HandoffBytes != 1000000 || m.Handoffs != 0 || m.Delivered != 0 || m.Series[len(m.Series)-1].KVBytes != 0 {
		t.Fatal(m)
	}
	for _, n := range []int64{0, 1, 3, 4, 5} {
		x.Hardware[0].Split.PrefillGPUs = n
		if _, err := Compare(t.Context(), b, x, nil); err == nil {
			t.Fatal("invalid partition", n)
		}
	}
}

func TestHandoffCannotBorrowSharedKVOrLeakMemoryAcrossCancellations(t *testing.T) {
	b, _ := testutil.Fixture(t)
	x := experiment(b)
	x.Failure, x.FailureSec, x.DownSec = "power-c", 0, 30
	x.Workload = "trace"
	x.Trace = []Arrival{{0, 100, 1, 60}, {80, 100, 1, 0}}
	x.Hardware = []Hardware{{Pool: "chat-b", GPU: "accel", GPUs: 2, MemoryMiB: 2, ParametersM: 1, WeightBits: 8, TP: 1, PP: 1, KVBytesPerToken: 8000, PageTokens: 16, RTTMS: 1, LinkMBps: 1000, Split: &Split{PrefillGPUs: 1, HandoffMS: 2}}}
	got, err := Compare(t.Context(), b, x, nil)
	if err != nil || got.Runs[0].Delivered != 1 || got.Runs[0].Cancelled != 1 {
		t.Fatal(got.Runs, err)
	}
	r := b.Snapshot.Resources["m-b"]
	r.Capacity = r.Protected + 1000000
	b.Snapshot.Resources["m-b"] = r
	x.Snapshot = scenario(b).Snapshot
	got, err = Compare(t.Context(), b, x, nil)
	if err != nil || got.Runs[0].Delivered != 0 || got.Runs[0].PeakKV != 0 {
		t.Fatal(got.Runs, err)
	}
}
