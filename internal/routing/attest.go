package routing

import (
	"bytes"
	"context"
	"fmt"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"net/http"
	"time"
)

type Checker interface {
	Check(context.Context, gateway.Probe) error
}

func (r Remote) Check(ctx context.Context, q gateway.Probe) error {
	req, err := http.NewRequestWithContext(ctx, "POST", r.Gateway+"/internal/check", bytes.NewReader(model.Canonical(q)))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	res, err := r.Transport.RoundTrip(req)
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode != 204 {
		return model.Fail(503, "gateway-unconfirmed")
	}
	return nil
}

func (r Remote) attest(ctx context.Context, p *Plane, s Snapshot, token string) error {
	v, err := p.preflight(&s)
	if err != nil {
		return err
	}
	gate, ok := p.gate.(Checker)
	if !ok {
		return model.Fail(412, "gateway-unconfirmed")
	}
	if err := gate.Check(ctx, s.check(p.cfg.Ingress)); err != nil {
		return err
	}
	if err := p.probe(ctx, &v, &s); err != nil {
		return err
	}
	if s.Until == 0 {
		p.state.Store(nil)
	} else if err := p.stage(ctx, &s); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", r.Control+"/v1/routing/paths/"+s.PlanID, bytes.NewReader(model.Canonical(v)))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("If-Match", fmt.Sprintf("\"%d\"", v.Policy))
	req.Header.Set("Idempotency-Key", model.NewID())
	res, err := r.Transport.RoundTrip(req)
	if err != nil {
		return err
	}
	res.Body.Close()
	if res.StatusCode != 204 {
		return model.Fail(503, "route-unconfirmed")
	}
	if s.Until == 0 {
		return nil
	}
	if err := gate.Check(ctx, s.check(p.cfg.Ingress)); err != nil {
		return err
	}
	if err := p.publish(s); err != nil {
		return err
	}
	if !p.current(ctx, p.state.Load()) {
		return model.Fail(503, "route-unconfirmed")
	}
	return nil
}

// Managed paths require live local authority even before tokenization. Snapshot
// TTL alone cannot show that the signed lease is still serving.
func (p *Plane) verifiedPath(ctx context.Context, s *Snapshot, path Path) error {
	if p.cfg.Managed || p.cfg.PlanID == "follow" {
		gate, ok := p.gate.(Checker)
		if !ok || s.Trust < 1 {
			return model.Fail(503, "gateway-unconfirmed")
		}
		check, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := gate.Check(check, s.check(p.cfg.Ingress)); err != nil {
			return model.Fail(503, "gateway-unconfirmed")
		}
	}
	return p.revalidate(ctx, s, path)
}
