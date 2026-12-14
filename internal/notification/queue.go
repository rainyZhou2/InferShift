package notification

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"infershift/internal/model"
	"infershift/internal/store"
)

type counts struct {
	Pending, Retrying, Blocked, Behind int
	Oldest                             int64
}
type queued struct {
	Event             Event
	State             string
	At, Due, FailedAt int64
	Attempts, Behind  int
}

const (
	partitions = 16
	pageSize   = 50
)

var queueCursor = regexp.MustCompile(`^(?:[a-z0-9][a-z0-9-]{0,62}|~)/(?:BLOCKED|PENDING|RETRYING)/[0-9]{20}/[a-z0-9][a-z0-9-]{0,62}$`)

func channelName(channel string) string {
	if channel == "" {
		return "~"
	}
	return channel
}

func (q pending) row() queued {
	e := q.Events[0]
	at := e.Alarm.Opened
	if e.Phase == "resolved" {
		at = e.Alarm.Resolved
	}
	state := "PENDING"
	if q.Blocked {
		state = "BLOCKED"
	} else if q.Attempts > 0 {
		state = "RETRYING"
	}
	e.ID = retryID(e)
	return queued{Event: e, At: at, State: state, Attempts: q.Attempts, Due: q.Due, FailedAt: q.FailedAt, Behind: len(q.Events) - 1}
}

func (q queued) key() string {
	return fmt.Sprintf("queue/%s%s/%s/%020d/%s", q.Event.Domain, channelName(q.Event.Channel), q.State, q.At, q.Event.Alarm.ID)
}
func (c *counts) add(row queued, n int) {
	switch row.State {
	case "BLOCKED":
		c.Blocked += n
	case "RETRYING":
		c.Retrying += n
	case "PENDING":
		c.Pending += n
	}
	c.Behind += row.Behind * n
}

func persist(tx *store.Tx, id string, old, next pending) error {
	var before, after queued
	if old.Indexed && len(old.Events) > 0 {
		before = old.row()
	}
	if len(next.Events) > 0 {
		next.Indexed = true
		after = next.row()
		tx.Put("outbox/"+id, next)
		tx.Put(after.key(), after)
	} else {
		tx.Delete("outbox/" + id)
	}
	if next.Blocked || len(next.Events) == 0 {
		tx.Delete("notify/" + id)
	} else {
		tx.Put("notify/"+id, next.Due)
	}
	if before.State != "" && before.key() != after.key() {
		tx.Delete(before.key())
	}
	if before.State == after.State && before.Behind == after.Behind {
		return nil
	}
	e := after.Event
	if after.State == "" {
		e = before.Event
	}
	// One cluster may enqueue several alarms in the same bounded transaction.
	h := fnv.New32a()
	h.Write([]byte(e.Cluster))
	key := fmt.Sprintf("queue-count/%s%02d", e.Domain, h.Sum32()%partitions)
	totals := map[string]counts{}
	if err := tx.Read(key, &totals); err != nil && !errors.Is(err, store.Missing) {
		return err
	}
	k := channelName(e.Channel)
	c := totals[k]
	c.add(before, -1)
	c.add(after, 1)
	if c.Pending < 0 || c.Retrying < 0 || c.Blocked < 0 || c.Behind < 0 {
		return model.Fail(503, "inconsistent-queue")
	}
	if c == (counts{}) {
		delete(totals, k)
	} else {
		totals[k] = c
	}
	tx.Put(key, totals)
	return nil
}

func (r Relay) queuePage(ctx context.Context, d string, query url.Values, out *report) error {
	channel, state, after := query.Get("channel"), query.Get("state"), query.Get("after")
	if channel != "" && channel != "~" && !model.ID.MatchString(channel) || !slices.Contains([]string{"", "BLOCKED", "PENDING", "RETRYING"}, state) {
		return model.Fail(400, "invalid-filter")
	}
	if after != "" && !queueCursor.MatchString(after) {
		return model.Fail(400, "invalid-cursor")
	}
	ids := make([]string, partitions)
	for i := range ids {
		ids[i] = fmt.Sprintf("%02d", i)
	}
	shards, err := store.Many[map[string]counts](ctx, r.db, "queue-count/"+d, ids)
	if err != nil {
		return err
	}
	combined := map[string]counts{}
	for _, m := range shards {
		for k, x := range m {
			if channel != "" && channel != k {
				continue
			}
			v := combined[k]
			v.Pending += x.Pending
			v.Retrying += x.Retrying
			v.Blocked += x.Blocked
			v.Behind += x.Behind
			combined[k] = v
			out.Totals.Pending += x.Pending
			out.Totals.Retrying += x.Retrying
			out.Totals.Blocked += x.Blocked
			out.Totals.Behind += x.Behind
		}
	}
	prefix := "queue/" + d
	var keys []string
	for k := range combined {
		out.Destinations = append(out.Destinations, k)
	}
	slices.SortFunc(out.Destinations, func(a, b string) int { return strings.Compare(a+"/", b+"/") })
	for _, k := range out.Destinations {
		c := combined[k]
		for _, group := range []struct {
			name  string
			count int
		}{{"BLOCKED", c.Blocked}, {"PENDING", c.Pending}, {"RETRYING", c.Retrying}} {
			if group.count == 0 {
				continue
			}
			part := k + "/" + group.name + "/"
			oldest, err := r.db.Scan(ctx, prefix+part, "", 1)
			if err != nil {
				return err
			}
			if len(oldest) > 0 {
				var t int64
				if _, err := fmt.Sscanf(strings.TrimPrefix(oldest[0], prefix+part), "%d/", &t); err != nil {
					return err
				}
				if out.Totals.Oldest == 0 || t < out.Totals.Oldest {
					out.Totals.Oldest = t
				}
			}
			if len(keys) > pageSize || state != "" && state != group.name {
				continue
			}
			cursor := ""
			if strings.HasPrefix(after, part) {
				cursor = prefix + after
			} else if after > part {
				continue
			}
			batch, err := r.db.Scan(ctx, prefix+part, cursor, pageSize+1-len(keys))
			if err != nil {
				return err
			}
			keys = append(keys, batch...)
		}
	}
	if len(keys) > pageSize {
		keys = keys[:pageSize]
		out.Next = strings.TrimPrefix(keys[pageSize-1], prefix)
	}
	rows, err := store.Many[queued](ctx, r.db, "", keys)
	if err != nil {
		return err
	}
	for _, key := range keys {
		v, ok := rows[key]
		if !ok {
			continue
		}
		out.Queue = append(out.Queue, v)
		if v.State == "BLOCKED" {
			out.Failed = append(out.Failed, failedEvent{v.Event, v.Attempts, v.FailedAt})
		}
	}
	return nil
}
