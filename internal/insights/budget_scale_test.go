package insights

import (
	"fmt"
	"os"
	"slices"
	"testing"

	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/testutil"
)

func TestBudgetUnknownWhenMemberMissing(t *testing.T) {
	b := Budget{Centers: []Center{{"root", "", nil, 100}, {"dept", "root", []string{"present", "absent"}, 100}}}
	c := Costs{Clusters: []ClusterCost{{Cluster: "present", Totals: Totals{GPUSeconds: 5, Micros: 1}}}}
	out, err := reconcile(b, c, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range out.Rows {
		if !r.Incomplete || r.State != "UNKNOWN" {
			t.Fatalf("missing child silently ignored: %+v", r)
		}
	}
	b.Invoices = []Invoice{{Cluster: "unassigned", ComputeMicros: 1}}
	out, err = reconcile(b, c, nil)
	if err != nil || !slices.Equal(out.Unallocated, []string{"unassigned"}) {
		t.Fatal("unallocated invoice missing", out, err)
	}
}

func TestBudgetFleetScale(t *testing.T) {
	s, a, _ := fixture(t)
	if bin := os.Getenv("ETCD_BIN"); bin != "" {
		s.DB = testutil.LocalEtcd(t, bin)("/budget/")
	}
	ctx := t.Context()
	var ids []string
	for i := range 8192 {
		ids = append(ids, fmt.Sprintf("site-%04d", i))
	}
	for batch := range slices.Chunk(ids, 48) {
		if err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
			for _, id := range batch {
				c := cluster()
				c.ID = id
				tx.Put("fleet/"+platform.Domain(a)+id, c)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	x := BudgetChange{"full", 0, []Center{{"root", "", ids, 100}}}
	if _, err := saveBudget(ctx, s, a, x); err != nil {
		t.Fatal(err)
	}
	x.Version = 1
	x.RequestID = "missing"
	x.Centers[0].Clusters[len(ids)-1] = "absent"
	if _, err := saveBudget(ctx, s, a, x); err == nil {
		t.Fatal("accepted absent cluster")
	}
	x.Centers[0].Clusters = append(ids, "extra")
	if _, err := owners(x.Centers); err == nil {
		t.Fatal("accepted more than 8192 clusters")
	}
}
