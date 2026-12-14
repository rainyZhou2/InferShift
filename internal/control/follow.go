package control

import (
	"context"
	"errors"
	"fmt"
	"infershift/internal/model"
	"infershift/internal/store"
)

func (p Plan) track(tx *store.Tx) {
	if len(p.Policy.Regional) == 0 {
		return
	}
	for ingress := range p.routes() {
		prefix := "managed/" + p.Domain + ingress + "/"
		rank := fmt.Sprintf("%016d/%s", model.MaxInt-p.Created, p.ID)
		switch p.State {
		case "PROPOSED":
			tx.Put(prefix+"2/"+rank, p.ID)
		case "APPROVED":
			tx.Delete(prefix + "2/" + rank)
			tx.Put(prefix+"1/"+rank, p.ID)
		case "RESERVED":
			tx.Delete(prefix + "1/" + rank)
		case "EXPIRED":
			tx.Delete(prefix + "1/" + rank)
			tx.Delete(prefix + "2/" + rank)
		}
	}
}
func (p Plan) own(tx *store.Tx, reserve bool) error {
	if len(p.Policy.Regional) == 0 {
		return nil
	}
	routes := p.routes()
	keys := make([]string, 0, len(routes))
	for ingress := range routes {
		keys = append(keys, "managed/"+p.Domain+ingress+"/0")
	}
	if err := tx.Prefetch(keys); err != nil {
		return err
	}
	for ingress := range routes {
		k := "managed/" + p.Domain + ingress + "/0"
		var id string
		if err := tx.Read(k, &id); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if reserve {
			if id != "" {
				return model.Fail(409, "ingress-occupied")
			}
			tx.Put(k, p.ID)
		} else {
			if id != p.ID {
				return model.Fail(409, "wrong-owner")
			}
			tx.Delete(k)
		}
	}
	return nil
}

func (s *Service) Follow(ctx context.Context, domain, ingress string) (string, error) {
	if !model.ID.MatchString(ingress) {
		return "", model.Fail(400, "invalid-ingress")
	}
	keys, err := s.DB.Scan(ctx, "managed/"+domain+ingress+"/", "", 1)
	if err != nil {
		return "", err
	}
	if len(keys) == 0 {
		return "", model.Fail(404, "no-plan")
	}
	return store.Get[string](ctx, s.DB, keys[0])
}
