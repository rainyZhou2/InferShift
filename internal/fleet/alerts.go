package fleet

import (
	"context"
	"infershift/internal/model"
	"infershift/internal/store"
	"slices"
	"strings"
)

type alarmRule struct {
	kind, level  string
	value, limit int64
	trigger      bool
}

func (c *Cluster) alarmRules(now int64) []alarmRule {
	m := c.Latest()
	fresh := c.Fresh(now)
	return []alarmRule{
		{"OFFLINE", "critical", now - m.At, Freshness, !fresh},
		{"UNHEALTHY", "critical", 0, 0, fresh && !m.Healthy},
		{"LATENCY_MISSING", "warning", m.RPS, 0, fresh && m.RPS > 0 && !m.LatencyValid()},
		{"TTFT", "critical", m.TTFT, c.Rules.TTFT, fresh && m.TTFT > c.Rules.TTFT},
		{"TPOT", "warning", m.TPOT, c.Rules.TPOT, fresh && m.TPOT > c.Rules.TPOT},
		{"GPU", "warning", m.Util, c.Rules.Util, fresh && m.Util > c.Rules.Util},
		{"KV", "warning", m.KV, c.Rules.KV, fresh && m.KV > c.Rules.KV},
	}
}

func AlarmLevel(kind string) string {
	for _, rule := range (&Cluster{}).alarmRules(0) {
		if rule.kind == kind {
			return rule.level
		}
	}
	return ""
}

// A persisted alarm can outlive the sample that opened it. Re-evaluate the
// rule on the current cluster revision before taking a protective action.
func (c *Cluster) CriticalNow(kind string, now int64) bool {
	if c.State != "ACTIVE" || c.Latest().At > now {
		return false
	}
	return slices.ContainsFunc(c.alarmRules(now), func(rule alarmRule) bool {
		return rule.kind == kind && rule.level == "critical" && rule.trigger
	})
}

func (s Service) assess(tx *store.Tx, domain string, c *Cluster, now int64) error {
	m := c.Latest()
	active := c.State == "ACTIVE" || c.State == "DRAINING"
	fresh := c.Fresh(now)
	checks := c.alarmRules(now)
	prior := len(c.Alarms)
	for _, rule := range checks {
		if active && (rule.kind == "TTFT" && m.TTFT == 0 || rule.kind == "TPOT" && m.TPOT == 0) {
			continue
		}
		open := slices.IndexFunc(c.Alarms, func(a Alarm) bool { return a.Kind == rule.kind && a.Resolved == 0 })
		var changed *Alarm
		if open >= 0 {
			if !active || !rule.trigger && fresh {
				c.Alarms[open].Resolved = now
				changed = &c.Alarms[open]
			}
		} else if active && rule.trigger {
			c.Alarms = append(c.Alarms, Alarm{ID: model.NewID(), Kind: rule.kind, Level: rule.level, Opened: now, Value: rule.value, Limit: rule.limit})
			changed = &c.Alarms[len(c.Alarms)-1]
			if fresh {
				changed.SampleAt = m.At
			}
		}
		if changed != nil {
			if changed.Resolved != 0 {
				if err := retainIncident(tx, domain, c, *changed, false); err != nil {
					return err
				}
			}
			c.AlarmVersion++
		}
		if changed != nil && s.Notify != nil {
			if err := s.Notify(tx, domain, c.ID, *changed); err != nil {
				return err
			}
		}
	}
	for i, a := range c.Alarms {
		if a.Resolved == 0 {
			if err := retainIncident(tx, domain, c, a, i >= prior); err != nil {
				return err
			}
		}
	}
	for len(c.Alarms) > 80 {
		i := slices.IndexFunc(c.Alarms, func(a Alarm) bool { return a.Resolved > 0 })
		if err := retainIncident(tx, domain, c, c.Alarms[i], false); err != nil {
			return err
		}
		c.Alarms = slices.Delete(c.Alarms, i, i+1)
	}
	return nil
}

func (s Service) List(ctx context.Context, domain string) ([]Cluster, error) {
	rows := make([]Cluster, 0)
	after := ""
	for {
		page, next, err := s.Page(ctx, domain, after, 128)
		if err != nil {
			return nil, err
		}
		rows = append(rows, page...)
		if next == "" {
			return rows, nil
		}
		after = next
	}
}

func (s Service) Page(ctx context.Context, domain, after string, limit int) ([]Cluster, string, error) {
	if limit < 1 || limit > 256 || after != "" && !model.ID.MatchString(after) {
		return nil, "", model.Fail(400, "invalid-cursor")
	}
	prefix := "fleet/" + domain
	if after != "" {
		after = prefix + after
	}
	keys, err := s.DB.Scan(ctx, prefix, after, limit+1)
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(keys) > limit {
		keys = keys[:limit]
		next = strings.TrimPrefix(keys[limit-1], prefix)
	}
	out := make([]Cluster, 0, len(keys))
	for segment := range slices.Chunk(keys, 16) {
		rows, err := store.Many[Cluster](ctx, s.DB, "", segment)
		if err != nil {
			return nil, "", err
		}
		for _, k := range segment {
			c, ok := rows[k]
			if !ok {
				return nil, "", model.Fail(503, "incomplete-fleet")
			}
			out = append(out, c)
		}
	}
	return out, next, nil
}

func (c Cluster) deadline() int64 {
	if c.State != "ACTIVE" && c.State != "DRAINING" || slices.ContainsFunc(c.Alarms, func(a Alarm) bool { return a.Kind == "OFFLINE" && a.Resolved == 0 }) {
		return 0
	}
	return c.Latest().At + Freshness
}
