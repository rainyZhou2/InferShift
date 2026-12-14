package limits

import (
	"errors"
	"infershift/internal/model"
	"infershift/internal/store"
)

type Quota struct{ GPUs, RPS, InFlight int64 }

func read(tx *store.Tx, key string) (Quota, error) {
	var q Quota
	if err := tx.Read(key, &q); err != nil && !errors.Is(err, store.Missing) {
		return Quota{}, err
	}
	return q, nil
}
func Read(tx *store.Tx, domain string) (Quota, error)  { return read(tx, "quota/"+domain) }
func Usage(tx *store.Tx, domain string) (Quota, error) { return read(tx, "used/"+domain) }
func (q Quota) Allows(used Quota) bool {
	return (q.RPS == 0 || used.RPS <= q.RPS) && (q.InFlight == 0 || used.InFlight <= q.InFlight) && (q.GPUs == 0 || used.GPUs <= q.GPUs)
}
func Apply(tx *store.Tx, domain string, delta Quota) error {
	v, err := Usage(tx, domain)
	if err != nil {
		return err
	}
	v.RPS += delta.RPS
	v.InFlight += delta.InFlight
	if v.RPS < 0 || v.InFlight < 0 {
		return model.Fail(409, "quota-accounting")
	}
	if delta.RPS > 0 || delta.InFlight > 0 {
		q, err := Read(tx, domain)
		if err != nil {
			return err
		}
		if !q.Allows(v) {
			return model.Fail(409, "project-quota")
		}
	}
	tx.Put("used/"+domain, v)
	return nil
}
