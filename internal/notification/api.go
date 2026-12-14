package notification

import (
	"cmp"
	"context"
	"errors"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
	"net/http"
	"net/url"
	"slices"
)

type setting struct {
	Version int64
	Paused  bool
}
type channel struct {
	ID, Kind, Level string
	setting
}
type failedEvent struct {
	Event    Event
	Attempts int
	At       int64
}
type report struct {
	Channels     []channel
	Failed       []failedEvent
	Relay        bool
	Queue        []queued
	Totals       counts
	Destinations []string
	Next         string
}
type command struct {
	RequestID, Action, ID string
	Version               int64
}

func retryID(e Event) string { return model.Hash([]string{e.Domain, e.Channel, e.ID})[7:39] }
func (r Relay) status(ctx context.Context, d string, query url.Values) (report, error) {
	out := report{Queue: []queued{}, Destinations: []string{}, Channels: []channel{}, Failed: []failedEvent{}, Relay: r.endpoint != ""}
	for k, v := range r.routes {
		if v.domain() != d {
			continue
		}
		active, err := store.Get[setting](ctx, r.db, "channel/"+k)
		if err != nil && !errors.Is(err, store.Missing) {
			return out, err
		}
		out.Channels = append(out.Channels, channel{v.ID, v.Kind, v.Level, active})
	}
	slices.SortFunc(out.Channels, func(a, b channel) int { return cmp.Compare(a.ID, b.ID) })
	err := r.queuePage(ctx, d, query, &out)
	return out, err
}
func (r Relay) change(ctx context.Context, a control.Identity, c command) error {
	if a.Role != "operator" {
		return model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(c.ID) || !model.ID.MatchString(c.RequestID) {
		return model.Fail(400, "invalid-id")
	}
	d := platform.Domain(a)
	hash := model.Hash([]any{a, c})
	return store.Update(ctx, r.db, func(tx *store.Tx) error {
		rid := "channel-receipt/" + d + c.RequestID
		var prior string
		if err := tx.Read(rid, &prior); err == nil {
			if prior != hash {
				return model.Fail(409, "idempotency-conflict")
			}
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		switch c.Action {
		case "RETRY":
			key := "undelivered/" + d + c.ID
			var event failedEvent
			if err := tx.Read(key, &event); err != nil {
				return err
			}
			e := event.Event
			id := e.Alarm.ID
			if e.Channel != "" {
				id = d + e.Channel + "/" + id
			}
			var q pending
			if err := tx.Read("outbox/"+id, &q); err != nil {
				return err
			}
			if !q.Blocked || len(q.Events) == 0 || q.Events[0].ID != e.ID {
				return model.Fail(409, "invalid-state")
			}
			if err := persist(tx, id, q, pending{Events: q.Events}); err != nil {
				return err
			}
			tx.Delete(key)
		case "PAUSE", "RESUME":
			if _, ok := r.routes[d+c.ID]; !ok {
				return store.Missing
			}
			var v setting
			key := "channel/" + d + c.ID
			if err := tx.Read(key, &v); err != nil && !errors.Is(err, store.Missing) {
				return err
			}
			if v.Version != c.Version {
				return model.Fail(412, "stale-version")
			}
			v.Paused = c.Action == "PAUSE"
			v.Version++
			tx.Put(key, v)
		default:
			return model.Fail(400, "invalid-action")
		}
		tx.Put(rid, hash)
		return nil
	})
}
func (r Relay) Register(mux *http.ServeMux, s *control.Service) {
	if r.db == nil {
		r.db = s.DB
	}
	mux.HandleFunc("GET /v1/channels", func(w http.ResponseWriter, req *http.Request) {
		out, err := r.status(req.Context(), platform.Domain(platform.Identity(req)), req.URL.Query())
		if err != nil {
			transport.Error(w, "", err)
			return
		}
		transport.JSON(w, 200, out)
	})
	mux.HandleFunc("POST /v1/channels", func(w http.ResponseWriter, req *http.Request) {
		var c command
		id := req.Header.Get("Idempotency-Key")
		if err := transport.Body(w, req, &c); err != nil {
			transport.Error(w, id, err)
			return
		}
		if id != c.RequestID {
			transport.Error(w, id, model.Fail(400, "key-mismatch"))
			return
		}
		if err := r.change(req.Context(), platform.Identity(req), c); err != nil {
			transport.Error(w, id, err)
			return
		}
		transport.JSON(w, 200, struct{ ID string }{c.ID})
	})
}
