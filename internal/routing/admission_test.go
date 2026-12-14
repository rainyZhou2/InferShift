package routing

import (
	"context"
	"errors"
	"testing"
	"time"

	"infershift/internal/model"
)

func TestQueueSaturationAndPreemption(t *testing.T) {
	q := &admission{slots: 1, capacity: 2}
	if err := q.enter(t.Context(), "a", 2, 0); err != nil {
		t.Fatal(err)
	}
	wait := func(subject string, priority int64, ctx context.Context) <-chan error {
		ch := make(chan error, 1)
		go func() { ch <- q.enter(ctx, subject, priority, 5000) }()
		return ch
	}
	until := func(size int) {
		deadline := time.Now().Add(time.Second)
		for q.depth() != size {
			if time.Now().After(deadline) {
				t.Fatal("queue stalled")
			}
			time.Sleep(time.Millisecond)
		}
	}
	first := wait("a", 2, t.Context())
	until(1)
	victim := wait("c", 0, t.Context())
	until(2)
	if err := q.enter(t.Context(), "c", 0, 1); err == nil {
		t.Fatal("saturation ignored")
	}
	fav := wait("b", 3, t.Context())
	var f *model.Fault
	if err := <-victim; !errors.As(err, &f) || f.Code != "queue-preempted" {
		t.Fatal(err)
	}
	q.leave()
	if err := <-fav; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	stopped := wait("d", 3, ctx)
	until(2)
	cancel()
	if err := <-stopped; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	q.leave()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	q.leave()
	if q.depth() != 0 || q.running != 0 {
		t.Fatal("leaked slots")
	}
}
func TestFairAdmissionAgesWaiters(t *testing.T) {
	now := time.Now()
	q := &admission{last: "a", waiting: []*waiter{{client: "a", priority: 2, since: now}, {client: "b", priority: 2, since: now}, {client: "a", priority: 0, since: now}}}
	if q.choose(now, false) != 1 {
		t.Fatal("single client monopolized queue")
	}
	q.waiting[2].since = now.Add(-time.Second)
	if q.choose(now, false) != 2 {
		t.Fatal("oldest lower class starved")
	}
}
