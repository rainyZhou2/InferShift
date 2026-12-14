package control

import (
	"fmt"
	"testing"
	"time"
)

func TestPartitionTakeover(t *testing.T) {
	r := setup(t)
	ctx := t.Context()
	one, err := r.partition(ctx, "watch", "a")
	if err != nil || !one("item") {
		t.Fatal(err)
	}
	two, err := r.partition(ctx, "watch", "b")
	if err != nil {
		t.Fatal(err)
	}
	one, err = r.partition(ctx, "watch", "a")
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for i := range 2000 {
		k := fmt.Sprint(i)
		if one(k) == two(k) {
			t.Fatal("not unique")
		}
		if one(k) {
			total++
		}
	}
	if total < 800 || total > 1200 {
		t.Fatal(total)
	}
	r.now = r.now.Add(6 * time.Second)
	one, err = r.partition(ctx, "watch", "a")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2000 {
		if !one(fmt.Sprint(i)) {
			t.Fatal("not taken over")
		}
	}
}
