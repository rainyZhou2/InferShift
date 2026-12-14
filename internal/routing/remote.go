package routing

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"time"

	"infershift/internal/gateway"
	"infershift/internal/model"
)

type Remote struct {
	ClockErrorMS     int64
	Transport        http.RoundTripper
	Control, Gateway string
	Token            func() (string, error)
}

func (r Remote) Handle(ctx context.Context, e gateway.Event) error {
	req, err := http.NewRequestWithContext(ctx, "POST", r.Gateway+"/internal/events", bytes.NewReader(model.Canonical(e)))
	if err != nil {
		return err
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.Transport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == 204 {
		return nil
	}
	if resp.StatusCode == 429 {
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
		var fault model.Fault
		if err == nil && len(raw) <= 4096 && model.Decode(raw, &fault) == nil && model.ID.MatchString(fault.RequestID) && fault.Retryable && (fault.Code == "rate-limit" || fault.Code == "concurrency-limit") {
			return model.Fail(429, fault.Code)
		}
	}
	return model.Fail(502, "gateway-unconfirmed")
}

func (r Remote) Refresh(ctx context.Context, p *Plane) (err error) {
	path := r.Control + "/v1/routing/snapshot/" + p.cfg.PlanID
	managed := p.cfg.Managed || p.cfg.PlanID == "follow"
	if managed {
		defer func() {
			if err != nil {
				p.state.Store(nil)
			}
		}()
		path += "?ingress=" + p.cfg.Ingress
	}
	req, err := http.NewRequestWithContext(ctx, "GET", path, nil)
	if err != nil {
		return err
	}
	token, err := r.Token()
	if err != nil || token == "" {
		return model.Fail(401, "token-unavailable")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := r.Transport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			p.state.Store(nil)
		}
		return model.Fail(503, "snapshot-unavailable")
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20+1))
	var snap Snapshot
	if err != nil || len(raw) > 4<<20 || model.Decode(raw, &snap) != nil {
		return model.Fail(503, "invalid-snapshot")
	}
	skew := (r.ClockErrorMS + 999) / 1000
	if snap.Permit != nil && (!managed || snap.Until == 0 || snap.Until > snap.Permit.Until) {
		return model.Fail(412, "invalid-permit")
	}
	if snap.Until > 0 {
		snap.Until -= skew
		if snap.Until <= p.now().Unix() {
			return model.Fail(412, "stale-snapshot")
		}
	}
	for i := range snap.Nodes {
		snap.Nodes[i].Until -= skew
	}
	if managed {
		return r.attest(ctx, p, snap, token)
	}
	return p.Apply(ctx, snap)
}

func (r Remote) Poll(ctx context.Context, p *Plane) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			job, cancel := context.WithTimeout(ctx, 3*time.Second)
			err := r.Refresh(job, p)
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Warn("router snapshot refresh failed", "plan", p.cfg.PlanID)
			}
			timer.Reset(2 * time.Second)
		}
	}
}
