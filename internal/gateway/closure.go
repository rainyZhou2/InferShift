package gateway

import (
	"context"
	"errors"
	"infershift/internal/model"
	"infershift/internal/store"
	"slices"
)

type Inquiry struct{ Route, Plan, RequestID string }
type Closure struct {
	Inquiry
	Drain, GrantID, Ticket, Outcome string
	Watermark                       int64
}

func (g *Gateway) Closure(ctx context.Context, q Inquiry) (Closure, error) {
	var out Closure
	if _, ok := g.Routes[q.Route]; !ok || !model.Digest.MatchString(q.Plan) || !model.ID.MatchString(q.RequestID) {
		return out, model.Fail(400, "invalid-inquiry")
	}
	err := store.Update(ctx, g.DB, func(tx *store.Tx) error {
		var d DrainProof
		if err := tx.Read("drained/"+q.Route+"/"+q.Plan, &d); err != nil {
			return err
		}
		if d.Route != q.Route || d.Plan != q.Plan || d.InFlight != 0 || d.Queued != 0 || d.Retrying != 0 || d.KV != 0 {
			return model.Fail(409, "invalid-drain")
		}
		out = Closure{Inquiry: q, Drain: model.Hash(d), GrantID: d.GrantID, Watermark: d.Watermark, Outcome: "NOT_ADMITTED"}
		var t terminal
		if err := tx.Read(terminalKey(q.Route, q.Plan, q.RequestID), &t); errors.Is(err, store.Missing) {
			return nil
		} else if err != nil {
			return err
		}
		out.Ticket = model.Hash(t)
		out.Outcome = t.Outcome
		if t.Outcome == "FINISHED" {
			return nil
		}
		var page DrainProof
		if err := tx.Read("drain/"+q.Route+"/"+t.GrantID+"/"+t.Proof, &page); err != nil {
			return err
		}
		if t.Outcome != "RECONCILED" || page.GrantID != d.GrantID || page.Plan != q.Plan || page.Route != q.Route || model.Hash(page) != t.Proof || !slices.Contains(page.Terminal, q.RequestID) {
			return model.Fail(409, "ticket-unconfirmed")
		}
		return nil
	})
	return out, err
}
