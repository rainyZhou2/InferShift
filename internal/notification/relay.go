package notification

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"time"

	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/store"
)

type Event struct {
	ID, Domain, Cluster, Phase string
	Alarm                      fleet.Alarm
	Channel                    string `json:",omitempty"`
}
type pending struct {
	Events           []Event
	Blocked, Indexed bool
	FailedAt         int64
	Attempts         int
	Due              int64
}

func Enqueue(tx *store.Tx, domain, cluster string, alarm fleet.Alarm) error {
	return enqueue(tx, domain, cluster, alarm, "", alarm.ID)
}
func enqueue(tx *store.Tx, domain, cluster string, alarm fleet.Alarm, channel, id string) error {
	phase := "opened"
	if alarm.Resolved > 0 {
		phase = "resolved"
	}
	key := "outbox/" + id
	var q pending
	if err := tx.Read(key, &q); err != nil && !errors.Is(err, store.Missing) {
		return err
	}
	old := q
	q.Events = append(q.Events, Event{alarm.ID + "-" + phase, domain, cluster, phase, alarm, channel})
	return persist(tx, id, old, q)
}

type Relay struct {
	db       store.Backend
	now      func() time.Time
	endpoint string
	client   *http.Client
	routes   map[string]Destination
	external *http.Client
}

func New(db store.Backend, now func() time.Time, origin string, config *tls.Config) Relay {
	if origin != "" {
		origin += "/v1/alerts"
	}
	return Relay{db: db, now: now, endpoint: origin, external: &http.Client{
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: config.RootCAs, MinVersion: tls.VersionTLS12}, MaxConnsPerHost: 4, IdleConnTimeout: 30 * time.Second}, Timeout: 4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, client: &http.Client{
		Transport:     &http.Transport{TLSClientConfig: config.Clone(), MaxConnsPerHost: 4, IdleConnTimeout: 30 * time.Second},
		Timeout:       3 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

func (r *Relay) TrustProviders(pool *x509.CertPool) {
	r.external.Transport.(*http.Transport).TLSClientConfig.RootCAs = pool
}
func (r Relay) send(ctx context.Context, e Event) error {
	if e.Channel != "" {
		d, ok := r.routes[e.Domain+e.Channel]
		if !ok {
			return errors.New("missing notification channel")
		}
		if d.Kind == "email" {
			return d.mail(ctx, e, r.external.Transport.(*http.Transport).TLSClientConfig)
		}
		req, err := d.webhook(ctx, e, r.now())
		if err != nil {
			return errors.New("invalid notification route")
		}
		res, err := r.external.Do(req)
		if err != nil {
			return errors.New("notification failed")
		}
		defer res.Body.Close()
		if res.StatusCode/100 != 2 || !accepted(d.Kind, res.Body) {
			return errors.New("notification rejected")
		}
		return nil
	}
	if r.endpoint == "" {
		return errors.New("unconfigured alert receiver")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.endpoint, bytes.NewReader(model.Canonical(e)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", e.ID)
	res, err := r.client.Do(req)
	if err != nil {
		return errors.New("alert transport failed")
	}
	defer res.Body.Close()
	if res.StatusCode/100 != 2 {
		return errors.New("alert receiver rejected delivery")
	}
	return nil
}

func (r Relay) Deliver(ctx context.Context, id string) error {
	key := "outbox/" + id
	q, err := store.Get[pending](ctx, r.db, key)
	if err != nil {
		return err
	}
	if !q.Indexed || q.Blocked || len(q.Events) == 0 || q.Due > r.now().Unix() {
		return nil
	}
	event := q.Events[0]
	failed := r.send(ctx, event)
	exhausted := false
	err = store.Update(ctx, r.db, func(tx *store.Tx) error {
		exhausted = false
		var current pending
		if err := tx.Read(key, &current); err != nil {
			if errors.Is(err, store.Missing) {
				return nil
			}
			return err
		}
		if len(current.Events) == 0 || current.Blocked || current.Events[0].ID != event.ID || current.Attempts != q.Attempts {
			return nil
		}
		old := current
		if failed != nil {
			current.Attempts++
			if current.Attempts < 10 {
				delay := int64(min(300, 1<<current.Attempts))
				current.Due = r.now().Unix() + delay + rand.Int64N(max(1, delay/4))
				return persist(tx, id, old, current)
			}
			current.Blocked = true
			current.FailedAt = r.now().Unix()
			tx.Put("undelivered/"+event.Domain+retryID(event), failedEvent{Event: event, Attempts: current.Attempts, At: r.now().Unix()})
			exhausted = true
			return persist(tx, id, old, current)
		}
		return persist(tx, id, old, pending{Events: current.Events[1:]})
	})
	if exhausted && err == nil {
		slog.Error("alert delivery exhausted", "event", event.ID)
	}
	return errors.Join(failed, err)
}
