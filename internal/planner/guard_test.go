package planner

import "testing"

func TestCellAndDeadline(t *testing.T) {
	for _, v := range []struct {
		n, c int
		ok   bool
	}{{38, 34, true}, {39, 1, false}, {37, 37, false}, {37, 36, true}} {
		if FitsCell(v.n, v.c) != v.ok {
			t.Fatal(v)
		}
	}
	if (Policy{HoldSec: 91, MaxSkewMS: 500}).VerificationSec() != 152 {
		t.Fatal("incomplete last window")
	}
}
