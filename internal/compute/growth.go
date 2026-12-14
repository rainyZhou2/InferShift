package compute

import (
	"context"

	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type Growth struct {
	Header
	ID, Cluster, UID, Digest, ResourceVersion, ObjectUID, DeviceHash string
	Ticket, ReadVersion                                              string `json:",omitempty"`
}

func WriteGrowth(ctx context.Context, s *control.Service, a control.Identity, q Growth) (Result, error) {
	if !model.ID.MatchString(q.RequestID) || !model.ID.MatchString(q.ID) || !model.ID.MatchString(q.Cluster) || !deviceID.MatchString(q.ObjectUID) || !deviceID.MatchString(q.ResourceVersion) || !model.Digest.MatchString(q.Digest) || !model.Digest.MatchString(q.DeviceHash) {
		return Result{}, model.Fail(400, "invalid-write")
	}
	key := platform.Domain(a) + q.Cluster
	path := "compute/growth/" + key + "/" + q.RequestID
	var out Result
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		c, p, err := bound(tx, a, q.Cluster)
		if err != nil {
			return err
		}
		if q.UID != p.UID {
			return model.Fail(403, "wrong-observer")
		}
		var snap Snapshot
		if err = tx.Read("compute/cluster/"+key, &snap); err != nil {
			return err
		}
		var previous receipt
		if err = optional(tx, path, &previous); err != nil {
			return err
		}
		pending := snap.Pending[q.ID]
		digest := model.Hash(q)
		if previous.Digest != "" {
			if previous.Digest != digest {
				return model.Fail(409, "idempotency-conflict")
			}
			out = previous.Result
			if q.Ticket == "" && pending.RequestID != q.RequestID {
				out.State = "RESOLVED"
			}
			return nil
		}
		now := s.Now().Unix()
		out = Result{q.ID, "ARMED", q.Version}
		if q.Ticket != "" {
			expected := q
			expected.RequestID = q.Ticket
			expected.Ticket, expected.ReadVersion = "", ""
			if pending != expected || !deviceID.MatchString(q.ReadVersion) || q.ReadVersion == q.ResourceVersion {
				return model.Fail(409, "write-unconfirmed")
			}
			delete(snap.Pending, q.ID)
			out.State = "RESOLVED"
			tx.Put("compute/growth-proof/"+key+"/"+q.Ticket, q)
		} else {
			r := snap.find(q.ID)
			if q.ReadVersion != "" || !snap.fresh(c, now) || q.DeviceHash != snap.DeviceHash || snap.Generation != q.Version || r == nil || r.Cancel || r.Frozen || r.Spec.Replicas <= 0 || r.Digest() != q.Digest || !snap.holdsAll() || r.Reserved != r.Spec.Replicas*r.Spec.Parallel {
				return model.Fail(409, "growth-unavailable")
			}
			if pending.RequestID != "" {
				return model.Fail(409, "deployment-write-pending")
			}
			if snap.Pending == nil {
				snap.Pending = map[string]Growth{}
			}
			snap.Pending[q.ID] = q
		}
		tx.Put(path, receipt{digest, a.Subject, out.State, now, out})
		tx.Put("compute/cluster/"+key, snap)
		return nil
	})
	return out, err
}
