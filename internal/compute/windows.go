package compute

import (
	"context"
	"errors"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type WindowReport struct {
	Header
	Cluster string
	Window  platform.DeploymentWindow
}

func validWindow(w platform.DeploymentWindow) bool {
	return model.ID.MatchString(w.ID) && w.Revision > 0 && w.From > 0 && w.Until-w.From >= 30 && w.Until-w.From <= 300 &&
		w.GroupRequests >= w.Requests && w.GroupRequests <= 1e9 && w.Requests >= 0 && w.Errors >= 0 && w.Errors <= w.Requests && w.Joint >= 0 && w.Joint <= w.Requests-w.Errors
}

func ObserveWindow(ctx context.Context, s *control.Service, a control.Identity, q WindowReport) (Result, error) {
	w := q.Window
	if a.Role != "observer" {
		return Result{}, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(q.RequestID) || !validWindow(w) {
		return Result{}, model.Fail(400, "invalid-window")
	}
	domain := platform.Domain(a)
	key := "compute/window-receipt/" + domain + q.RequestID
	digest := model.Hash([]any{a.Subject, q})
	result := Result{w.ID, "OBSERVED", w.Revision}
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		c, _, err := bound(tx, a, q.Cluster)
		if err != nil {
			return err
		}
		var prior receipt
		if err = tx.Read(key, &prior); err == nil {
			if prior.Digest != digest {
				return model.Fail(409, "idempotency-conflict")
			}
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		now := s.Now().Unix()
		var snap Snapshot
		if err = tx.Read("compute/cluster/"+domain+q.Cluster, &snap); err != nil {
			return err
		}
		r := snap.find(w.ID)
		if q.Version != generation(c) || q.Version != snap.Generation || r == nil || r.Version != w.Revision {
			return model.Fail(412, "stale-version")
		}
		last := snap.Windows[w.ID]
		if w.From < max(c.Changed, r.Changed) || w.Until > now || now-w.Until >= Freshness || last.Revision == w.Revision && last.Until > w.From {
			return model.Fail(409, "stale-window")
		}
		if snap.Windows == nil {
			snap.Windows = map[string]platform.DeploymentWindow{}
		}
		snap.Windows[w.ID] = w
		tx.Put("compute/cluster/"+domain+q.Cluster, snap)
		tx.Put(key, receipt{digest, a.Subject, "WINDOW", now, result})
		return nil
	})
	return result, err
}

func validCriteria(c *PromotionCriteria) bool {
	return c != nil && c.MinRequests >= 1 && c.MinRequests <= 1e9 && c.MinJointBPS > 0 && c.MinJointBPS <= 10000 && c.MaxErrorBPS >= 0 && c.MaxErrorBPS <= 10000-c.MinJointBPS
}

func (s Snapshot) verified(r, current *Release, now int64) bool {
	w := s.Windows[r.Spec.ID]
	c := r.Criteria
	return validCriteria(c) && validWindow(w) && w.Revision == r.Version && w.ID == r.Spec.ID &&
		w.From >= max(r.Changed, r.HealthySince, current.HealthySince) && w.Until <= now && now-w.Until < Freshness &&
		w.Requests >= c.MinRequests && w.Errors*10000 <= w.Requests*c.MaxErrorBPS && w.Joint*10000 >= w.Requests*c.MinJointBPS
}

type promotionRecord struct {
	Action, Operator, Observer string
	At, ClusterGeneration      int64
	Peer                       string
	PeerVersion                int64
	Criteria                   PromotionCriteria
	Window                     platform.DeploymentWindow
}
