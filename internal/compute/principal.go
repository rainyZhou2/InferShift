package compute

import "infershift/internal/model"

type Principal struct {
	ID, Version, Image, State string
	Changed                   int64
}

func group(spec Spec) string { return spec.Model + "/" + spec.Stage }

func (s *Snapshot) remember(r *Release, state string, now int64) {
	if s.Principals == nil {
		s.Principals = map[string]Principal{}
	}
	s.Principals[group(r.Spec)] = Principal{r.Spec.ID, r.Spec.Version, r.Artifact.Image, state, now}
}

func (s *Snapshot) rollout(r *Release, q Mutation, now int64) error {
	key := group(r.Spec)
	before := s.Principals[key]
	if before.ID == "" {
		for i := range s.Releases {
			peer := &s.Releases[i]
			if sameGroup(peer.Spec, r.Spec) && (peer.Weight == 100 || peer.Weight > 0 && peer.Prior == "") {
				s.remember(peer, "ACTIVE", peer.Changed)
				before = s.Principals[key]
				break
			}
		}
	}
	if q.Action == "RESTORE" {
		if before.State != "DRAINED" || before.Image != r.Artifact.Image || before.Version != r.Spec.Version || !r.Healthy() || !s.fits(r.Spec.Key()) || s.At <= before.Changed {
			return model.Fail(409, "rollback-unavailable")
		}
		for _, peer := range s.Releases {
			if sameGroup(peer.Spec, r.Spec) && (peer.Weight != 0 || peer.Frozen) {
				return model.Fail(409, "group-frozen")
			}
		}
		r.Weight = 100
		r.Prior = ""
		r.PriorRevision = 0
		r.Criteria = nil
	} else if err := s.applyRollout(r, q, now); err != nil {
		return err
	}
	switch q.Action {
	case "ABORT", "DRAIN":
		if before.ID == "" {
			return model.Fail(409, "rollback-unavailable")
		}
		before.State = "DRAINED"
		if q.Action == "ABORT" {
			before.State = "FROZEN"
		}
		before.Changed = now
		s.Principals[key] = before
	case "ROLLBACK":
		for i := range s.Releases {
			if peer := &s.Releases[i]; sameGroup(peer.Spec, r.Spec) && peer.Weight == 100 {
				s.remember(peer, "ACTIVE", now)
			}
		}
	case "RESUME", "RESTORE", "PROMOTE", "BLUE_GREEN":
		s.remember(r, "ACTIVE", now)
	}
	return nil
}
