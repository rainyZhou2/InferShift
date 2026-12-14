package insights

import (
	"infershift/internal/model"
	"testing"
)

func TestBudgetLedger(t *testing.T) {
	s, a, _ := fixture(t)
	c := cluster()
	archiveSeries(t, s, a, c)
	x := BudgetChange{"save", 0, []Center{{"root", "", nil, 100}, {"dept", "root", []string{c.ID}, 80}}}
	ctx := t.Context()
	if _, err := saveBudget(ctx, s, a, x); err != nil {
		t.Fatal(err)
	}
	inv := Invoice{"record", 1, "inv1", c.ID, s.Now().Unix() / 86400, 90, 15, 5}
	for range 2 {
		if v, err := recordInvoice(ctx, s, a, inv); err != nil || v != 2 {
			t.Fatal(v, err)
		}
	}
	inv.RequestID = "duplicate"
	inv.Version = 2
	_, err := recordInvoice(ctx, s, a, inv)
	checkCode(t, err, "duplicate-invoice")
	rpt, err := budgetReport(ctx, s, a, 7)
	if err != nil || rpt.Version != 2 || rpt.Tenant != a.Tenant || rpt.Scope != a.Scope || rpt.ThroughDay != inv.Day || len(rpt.Rows) != 2 || rpt.Rows[0].BilledMicros != 110 || rpt.Rows[1].State != "OVER" || len(rpt.Invoices) != 1 {
		t.Fatal(rpt, err)
	}
	x.RequestID = "old"
	_, err = saveBudget(ctx, s, a, x)
	checkCode(t, err, "stale-version")
	a.Scope = "other"
	if rpt, err := budgetReport(ctx, s, a, 7); err != nil || rpt.Version != 0 || len(rpt.Invoices) != 0 {
		t.Fatal(rpt, err)
	}
	a.Role = "auditor"
	_, err = recordInvoice(ctx, s, a, inv)
	checkCode(t, err, "forbidden")
}
func TestBudgetProjection(t *testing.T) {
	for _, tree := range [][]Center{
		{{"a", "b", nil, 10}, {"b", "a", nil, 20}},
		{{"a", "", []string{"c"}, 10}, {"b", "a", []string{"c"}, 10}},
		{{"a", "", nil, 0}},
	} {
		if _, err := owners(tree); err == nil {
			t.Fatal(tree)
		}
	}
	b := Budget{Centers: []Center{{"a", "", []string{"c"}, 100}}}
	c := Costs{Clusters: []ClusterCost{{Cluster: "c", Totals: Totals{GPUSeconds: 10, Micros: 82}, Rate: Rate{MicrosPerGPUHour: 10}}}}
	f := []Forecast{{Cluster: "c", State: "ADVISORY", Estimate: &Estimate{AddGPUs: 2}}}
	out, err := reconcile(b, c, f)
	if err != nil || out.Rows[0].State != "WARN" || out.Purchases[0].HourlyMicros != 20 {
		t.Fatal(out, err)
	}
	c.Clusters[0].GapSeconds = 1
	out, err = reconcile(b, c, f)
	if err != nil || out.Rows[0].State != "UNKNOWN" {
		t.Fatal(out, err)
	}
	b.Invoices = []Invoice{{ComputeMicros: model.MaxInt, Cluster: "c"}, {ComputeMicros: 1, Cluster: "c"}}
	if _, err := reconcile(b, c, f); err == nil {
		t.Fatal("overflow")
	}
}

func TestBudgetRejectsLedgerOverflowBeforeCommitting(t *testing.T) {
	s, a, _ := fixture(t)
	c := cluster()
	archiveSeries(t, s, a, c)
	x := Invoice{"first", 0, "first", c.ID, s.Now().Unix() / 86400, model.MaxInt / 3, model.MaxInt / 3, model.MaxInt / 3}
	if _, err := recordInvoice(t.Context(), s, a, x); err != nil {
		t.Fatal(err)
	}
	x.ID, x.RequestID, x.Version = "second", "second", 1
	_, err := recordInvoice(t.Context(), s, a, x)
	checkCode(t, err, "cost-overflow")
	x.ComputeMicros, x.StorageMicros, x.NetworkMicros = 1, 0, 0
	if _, err := recordInvoice(t.Context(), s, a, x); err != nil {
		t.Fatal("failed request committed", err)
	}
}
