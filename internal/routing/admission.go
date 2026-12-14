package routing

import (
	"context"
	"slices"
	"sync"
	"time"

	"infershift/internal/model"
)

type waiter struct {
	client   string
	priority int64
	since    time.Time
	ready    chan error
}

type admission struct {
	mu                       sync.Mutex
	slots, capacity, running int
	last                     string
	waiting                  []*waiter
}

func (q *admission) depth() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.waiting)
}

func (q *admission) choose(now time.Time, victim bool) int {
	rank := func(w *waiter) int64 {
		v := (w.priority + int64(now.Sub(w.since)/(200*time.Millisecond))) * 2
		if w.client != q.last {
			v++
		}
		return v
	}
	best := 0
	for i, w := range q.waiting {
		if victim && rank(w) <= rank(q.waiting[best]) || !victim && rank(w) > rank(q.waiting[best]) {
			best = i
		}
	}
	return best
}

func (q *admission) enter(ctx context.Context, client string, priority, ms int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	q.mu.Lock()
	if q.running < q.slots {
		q.running++
		q.last = client
		q.mu.Unlock()
		return nil
	}
	if ms <= 0 || q.capacity <= 0 {
		q.mu.Unlock()
		return model.Fail(429, "queue-full")
	}
	now := time.Now()
	w := &waiter{client, priority, now, make(chan error, 1)}
	if len(q.waiting) == q.capacity {
		i := q.choose(now, true)
		low := q.waiting[i]
		if priority <= low.priority+int64(now.Sub(low.since)/(200*time.Millisecond)) {
			q.mu.Unlock()
			return model.Fail(429, "queue-full")
		}
		low.ready <- model.Fail(429, "queue-preempted")
		q.waiting = slices.Delete(q.waiting, i, i+1)
	}
	q.waiting = append(q.waiting, w)
	q.mu.Unlock()
	timer := time.NewTimer(time.Duration(ms) * time.Millisecond)
	defer timer.Stop()
	var err error
	select {
	case err = <-w.ready:
		return err
	case <-ctx.Done():
		err = ctx.Err()
	case <-timer.C:
		err = model.Fail(429, "queue-timeout")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if i := slices.Index(q.waiting, w); i >= 0 {
		q.waiting = slices.Delete(q.waiting, i, i+1)
	} else if <-w.ready == nil {
		// A permit may have arrived concurrently with cancellation.
		q.next()
	}
	return err
}

func (q *admission) next() {
	if len(q.waiting) == 0 {
		q.running--
		return
	}
	i := q.choose(time.Now(), false)
	w := q.waiting[i]
	q.waiting = slices.Delete(q.waiting, i, i+1)
	q.last = w.client
	w.ready <- nil
}

func (q *admission) leave() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.next()
}
