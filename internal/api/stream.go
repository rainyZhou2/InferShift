package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
)

func (s Server) page(w http.ResponseWriter, r *http.Request) {
	a := platform.Identity(r)
	rows, next, err := s.Service.Fleet().Page(r.Context(), platform.Domain(a), r.URL.Query().Get("after"), 128)
	if err != nil {
		transport.Error(w, "", err)
		return
	}
	now := s.Service.Now().Unix()
	out := make([]control.ClusterView, 0, len(rows))
	for _, c := range rows {
		out = append(out, control.ClusterView{Cluster: c, CanActivate: c.CanActivate(now), DrainConfirmed: c.DrainConfirmed(now)})
	}
	transport.JSON(w, 200, struct {
		Clusters []control.ClusterView
		Next     string
	}{out, next})
}

func (s Server) stream(w http.ResponseWriter, r *http.Request) {
	feed, ok := s.Service.DB.(store.Feed)
	if !ok {
		transport.Error(w, "", model.Fail(503, "stream-unavailable"))
		return
	}
	select {
	case s.streams <- struct{}{}:
		defer func() { <-s.streams }()
	default:
		transport.Error(w, "", model.Fail(429, "stream-busy"))
		return
	}
	a := platform.Identity(r)
	d := platform.Domain(a)
	prefix := "signal/" + d
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	after, _ := strconv.ParseInt(r.Header.Get("Last-Event-ID"), 10, 64)
	head, err := feed.Head(ctx, prefix)
	if err != nil {
		transport.Error(w, "", err)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	rc := http.NewResponseController(w)
	send := func(name string, rev int64, data any) error {
		if rev >= 0 {
			if _, err := fmt.Fprintf(w, "id: %d\n", rev); err != nil {
				return err
			}
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, model.Canonical(data)); err != nil {
			return err
		}
		return rc.Flush()
	}
	if after <= 0 || after > head {
		after = head
		if send("refresh", head, s.Service.Now().Unix()) != nil {
			return
		}
	} else if send("pulse", -1, s.Service.Now().Unix()) != nil {
		return
	}
	changes := make(chan store.Change, 16)
	done := make(chan error, 1)
	go func() {
		done <- feed.Follow(ctx, prefix, after, func(v store.Change) error {
			select {
			case changes <- v:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case err := <-done:
			if errors.Is(err, store.Reset) {
				_ = send("refresh", 0, s.Service.Now().Unix())
			}
			return
		case <-tick.C:
			if who, _, err := s.session(r); err != nil || who != a {
				_ = send("reauth", -1, 0)
				return
			}
			if send("pulse", -1, s.Service.Now().Unix()) != nil {
				return
			}
		case delta := <-changes:
			ids := map[string]bool{}
			refresh := false
			add := func(v store.Change) {
				for _, k := range v.Keys {
					if id, found := strings.CutPrefix(k, "cluster/"); found && model.ID.MatchString(id) {
						ids[id] = true
					} else {
						refresh = true
					}
				}
			}
			add(delta)
			for len(changes) > 0 && len(ids) < 24 {
				delta = <-changes
				add(delta)
			}
			now := s.Service.Now().Unix()
			if refresh || len(ids) > 32 {
				if send("refresh", delta.Revision, now) != nil {
					return
				}
				continue
			}
			keys := make([]string, 0, len(ids))
			for id := range ids {
				keys = append(keys, id)
			}
			rows, err := store.Many[fleet.Cluster](ctx, s.Service.DB, "fleet/"+d, keys)
			if err != nil {
				return
			}
			views := make([]control.ClusterView, 0, len(rows))
			for _, c := range rows {
				views = append(views, control.ClusterView{Cluster: c, CanActivate: c.CanActivate(now), DrainConfirmed: c.DrainConfirmed(now)})
			}
			if who, _, err := s.session(r); err != nil || who != a {
				_ = send("reauth", -1, 0)
				return
			}
			if send("clusters", delta.Revision, struct {
				Now      int64
				Clusters []control.ClusterView
			}{now, views}) != nil {
				return
			}
		}
	}
}
