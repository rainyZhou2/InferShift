package control

import (
	"context"
	"errors"
	"slices"
	"strconv"

	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

type ExecutionView struct {
	IssuanceAudit                       *Audit `json:",omitempty"`
	PermitAudit                         *Audit `json:",omitempty"`
	AtomicDigest                        string `json:",omitempty"`
	PermitUntil                         int64  `json:",omitempty"`
	Plan, State, Group                  string
	At, ObservedAt, Windows, LastWindow int64
	Reserved                            bool
	Entries                             []RouteStatus
}
type RouteStatus struct {
	Route, GrantID, Status string
	Seq, IntentRPS         int64
	Observed               *authority.Receipt `json:",omitempty"`
}

func (s *Service) Execution(ctx context.Context, a Identity, id string) (ExecutionView, error) {
	var out ExecutionView
	if !slices.Contains([]string{"operator", "sre", "approver", "executor", "auditor"}, a.Role) {
		return out, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(id) {
		return out, model.Fail(400, "invalid-plan")
	}
	key := a.domain() + id
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var p Plan
		if err := tx.Read("plans/"+key, &p); err != nil {
			return err
		}
		var seen IngressRead
		if err := tx.Read("ingress-read/"+key, &seen); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		var commit groupCommit
		out = ExecutionView{Plan: id, State: p.State, At: s.Now().Unix(), ObservedAt: seen.At, Windows: p.Windows, LastWindow: p.LastWindow, Reserved: p.Reserved, Entries: []RouteStatus{}}
		out.AtomicDigest = p.Decision.AtomicDigest
		// Old releases lack these optional receipts. Never synthesize one
		// from current state or treat a missing receipt as a fresh permit.
		if p.Operation != "" {
			var issued Audit
			if err := tx.Read("audit/@issuance/"+key+"/"+p.Operation, &issued); err == nil {
				out.IssuanceAudit = &issued
			} else if !errors.Is(err, store.Missing) {
				return err
			}
		}
		if p.Request.AtomicShards {
			if permit, err := ReadAtomicPermit(tx, p, out.At); err == nil && permit != nil {
				out.PermitUntil = permit.Until
				var published Audit
				if err := tx.Read("audit/@permit/"+key+"/"+strconv.FormatInt(permit.Until, 10), &published); err == nil {
					if published.Plan != p.ID || published.Evidence != model.Hash(*permit) {
						return model.Fail(503, "permit-audit-conflict")
					}
					out.PermitAudit = &published
				} else if !errors.Is(err, store.Missing) {
					return err
				}
			} else if err != nil {
				var fault *model.Fault
				if !errors.As(err, &fault) {
					return err
				}
			}
		}
		if err := tx.Read("activation/"+key, &commit); err == nil {
			out.Group = model.Hash(commit)
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		receipts := map[string]authority.Receipt{}
		for _, r := range seen.Rows {
			receipts[r.Limit.Route()] = r
		}
		var signed []authority.Grant
		if indexedRegions(p) && len(p.Commands) > 0 {
			if err := tx.Read(p.signedKey(), &signed); err != nil && !errors.Is(err, store.Missing) {
				return err
			}
		}
		for i, c := range p.Commands {
			l := c.Limits[0]
			v := RouteStatus{Route: l.Route(), GrantID: c.ID, IntentRPS: l.RPS, Seq: c.Seq, Status: "PENDING"}
			if r, ok := receipts[v.Route]; ok {
				v.Observed = &r
				var g authority.Grant
				if indexedRegions(p) {
					if len(signed) == len(p.Commands) && signed[i].ID == c.ID {
						g = signed[i]
					}
				} else if err := tx.Read("signed/"+c.ID, &g); err != nil && !errors.Is(err, store.Missing) {
					return err
				}
				switch {
				case len(g.Limits) != 1 || g.Digest() != r.Digest || g.Limits[0] != r.Limit:
					v.Status = "UNCONFIRMED"
				case r.Frozen:
					v.Status = "FROZEN"
				case r.Limit.RPS == 0 && r.Drained && r.Active == 0:
					v.Status = "DRAINED"
				case r.Limit.RPS == 0:
					v.Status = "DRAINING"
				case r.Drained || seen.At > out.At || seen.At+PathTTL <= out.At || p.Request.AtomicShards && out.PermitUntil <= out.At || r.LeaseUntil <= out.At || r.Group == "" || out.Group != r.Group:
					v.Status = "UNCONFIRMED"
				default:
					v.Status = "LEASED"
				}
			}
			out.Entries = append(out.Entries, v)
		}
		return nil
	})
	return out, err
}
