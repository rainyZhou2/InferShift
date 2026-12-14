package control

import (
	"context"
	"infershift/internal/authority"
	"infershift/internal/model"
	"infershift/internal/store"
)

type renewer interface {
	Renew(context.Context, authority.Lease) (authority.Receipt, error)
}

func (s *Service) activate(tx *store.Tx, p *Plan) error {
	if !s.StrictObservations {
		return nil
	}
	if err := p.prefetchFences(tx); err != nil {
		return err
	}
	until := s.Now().Unix() + authority.LeaseSec
	for i, cmd := range p.Commands {
		route := "fences/" + cmd.Limits[0].Route()
		var f fence
		if err := tx.Read(route, &f); err != nil {
			return err
		}
		if f.Owner != p.key() || f.Epoch != cmd.Epoch || f.Seq != cmd.Seq {
			return model.Fail(409, "epoch-conflict")
		}
		f.Seq++
		cmd.Seq = f.Seq
		cmd.ID = model.NewID()
		cmd.LeaseUntil = until
		cmd.Atomic = p.Decision.AtomicDigest
		cmd.Commit = model.Hash([]any{cmd.Commit, cmd.ID, cmd.Seq, until})
		p.Commands[i] = cmd
		tx.Put(route, f)
	}
	p.writeIntents(tx)
	return nil
}
