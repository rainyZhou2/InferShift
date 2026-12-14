package incidents

import (
	"cmp"
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

const pageSize = 32

type summary struct {
	Cluster, Alarm, Kind, Assignee string
	Opened, Resolved, Version      int64
	Legacy                         bool
}

type page struct {
	Incidents []summary
	Next      string
}

func load(tx *store.Tx, d, cluster, id string) (fleet.Incident, Review, error) {
	var review Review
	var event fleet.Incident
	key := d + cluster + "/" + id
	if err := tx.Read("review/"+key, &review); err != nil && !errors.Is(err, store.Missing) {
		return event, review, err
	}
	if err := tx.Read("incident/"+key, &event); !errors.Is(err, store.Missing) {
		return event, review, err
	}
	var c fleet.Cluster
	if err := tx.Read("fleet/"+d+cluster, &c); err != nil && !errors.Is(err, store.Missing) {
		return event, review, err
	}
	for _, a := range c.Alarms {
		if a.ID == id {
			return fleet.LegacyIncident(&c, a), review, nil
		}
	}
	if review.Version > 0 {
		return fleet.Incident{Legacy: true, Alarm: fleet.Alarm{ID: id}}, review, nil
	}
	return event, review, store.Missing
}

func detail(ctx context.Context, s *control.Service, d, cluster, id, after string) (Analysis, error) {
	var out Analysis
	if !model.ID.MatchString(cluster) || !model.ID.MatchString(id) || after != "" && !model.ID.MatchString(after) {
		return out, model.Fail(400, "invalid-id")
	}
	var v fleet.Incident
	var review Review
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var err error
		v, review, err = load(tx, d, cluster, id)
		return err
	})
	if err != nil {
		return out, err
	}
	var graph map[string][]string
	if v.Snapshot != "" {
		snap, err := store.Get[planner.Snapshot](ctx, s.DB, "inputs/"+d+v.Snapshot)
		if err != nil && !errors.Is(err, store.Missing) {
			return out, err
		}
		if err == nil && snap.Revision == v.Revision && model.Hash(snap) == v.Snapshot {
			graph = snap.Graph
		}
	}
	out = analyze(cluster, v, graph, s.Now().Unix())
	out.Review = review
	prefix := "review-log/" + d + cluster + "/" + id + "/"
	if after != "" {
		after = prefix + after
	}
	keys, err := s.DB.Scan(ctx, prefix, after, pageSize+1)
	if err != nil {
		return out, err
	}
	if len(keys) > pageSize {
		keys = keys[:pageSize]
		out.NextHistory = strings.TrimPrefix(keys[pageSize-1], prefix)
	}
	rows, err := store.Many[Review](ctx, s.DB, "", keys)
	if err != nil {
		return out, err
	}
	for _, k := range keys {
		if row, ok := rows[k]; ok && row.Version <= review.Version {
			out.History = append(out.History, row)
		}
	}
	slices.SortFunc(out.History, func(a, b Review) int { return cmp.Compare(b.Version, a.Version) })
	return out, nil
}

func list(ctx context.Context, db store.Backend, d string, q url.Values) (page, error) {
	out := page{Incidents: []summary{}}
	cluster, alarm, after := q.Get("cluster"), q.Get("alarm"), q.Get("after")
	if cluster != "" && !model.ID.MatchString(cluster) || alarm != "" && (!model.ID.MatchString(alarm) || cluster == "") {
		return out, model.Fail(400, "invalid-id")
	}
	if after != "" {
		c, id, ok := strings.Cut(after, "/")
		if !ok || !model.ID.MatchString(c) || !model.ID.MatchString(id) || cluster != "" && cluster != c || alarm != "" {
			return out, model.Fail(400, "invalid-cursor")
		}
	}
	var keys []string
	if alarm != "" {
		keys = []string{cluster + "/" + alarm}
	} else {
		for _, prefix := range []string{"incident/" + d, "review/" + d} {
			start, cursor := prefix, ""
			if cluster != "" {
				start += cluster + "/"
			}
			if after != "" {
				cursor = prefix + after
			}
			rows, err := db.Scan(ctx, start, cursor, pageSize+1)
			if err != nil {
				return out, err
			}
			for _, k := range rows {
				keys = append(keys, strings.TrimPrefix(k, prefix))
			}
		}
		slices.Sort(keys)
		keys = slices.Compact(keys)
	}
	if len(keys) > pageSize {
		keys = keys[:pageSize]
		out.Next = keys[pageSize-1]
	}
	events, err := store.Many[fleet.Incident](ctx, db, "incident/"+d, keys)
	if err != nil {
		return out, err
	}
	reviews, err := store.Many[Review](ctx, db, "review/"+d, keys)
	if err != nil {
		return out, err
	}
	for _, k := range keys {
		v, ok := events[k]
		r := reviews[k]
		if !ok && r.Version == 0 {
			continue
		}
		c, id, _ := strings.Cut(k, "/")
		out.Incidents = append(out.Incidents, summary{
			Cluster: c, Alarm: id, Kind: v.Alarm.Kind, Opened: v.Alarm.Opened, Resolved: v.Alarm.Resolved,
			Version: r.Version, Assignee: r.Assignee, Legacy: !ok || v.Legacy,
		})
	}
	return out, nil
}
