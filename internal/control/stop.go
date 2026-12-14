package control

import (
	"infershift/internal/model"
	"infershift/internal/store"
)

func (s *Service) stop(tx *store.Tx, p *Plan) error {
	if len(p.Commands) == 0 || len(p.Decision.Steps) == 0 || len(p.Commands) != len(p.Decision.Steps[0].Limits) {
		return model.Fail(409, "incomplete-intent")
	}
	renew := false
	for _, cmd := range p.Commands {
		if len(cmd.Limits) != 1 || cmd.Trust > s.Trust || cmd.Trust == s.Trust && (cmd.KeyID != s.KeyID || cmd.Issuer != s.Issuer) {
			return model.Fail(409, "trust-rotation-required")
		}
		renew = renew || cmd.Trust < s.Trust || cmd.Limits[0].RPS > 0
	}
	if !renew {
		return nil
	}
	if p.Request.AtomicShards {
		tx.Delete("atomic-stage/" + p.key())
		tx.Delete("atomic-live/" + p.key())
	}
	return s.prepare(tx, p, true)
}
