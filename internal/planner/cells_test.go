package planner

import (
	"fmt"
	"infershift/internal/model"
	"testing"
)

func TestIngressCellsUseOneSharedReservation(t *testing.T) {
	p := Policy{Regional: map[string]string{"a": "first", "b": "second"}}
	var limits []model.Limit
	for i := range 24 {
		ingress := []string{"a", "b"}[i%2]
		limits = append(limits, model.Limit{Ingress: ingress, Pool: "p-" + ingress, Class: fmt.Sprintf("t-%d", i), RPS: 1})
	}
	cells, ok := p.Cells(limits, 9, 2)
	if !ok || len(cells) != 2 || len(cells["a"]) != 12 || len(cells["b"]) != 12 {
		t.Fatal(cells)
	}
	if _, ok := p.Cells(limits, 60, 2); ok {
		t.Fatal("oversized transaction")
	}
	limits[1] = limits[0]
	if _, ok := p.Cells(limits, 9, 2); ok {
		t.Fatal("duplicate route")
	}
}
