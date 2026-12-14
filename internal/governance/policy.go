package governance

import (
	"context"
	"errors"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"infershift/internal/control"
	"infershift/internal/limits"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type Member struct {
	Subject, Role, External string
	Disabled                bool
}
type Profile struct {
	Organization, Project string
	Enforced              bool
	Version               int64
	Members               []Member
	Quota                 limits.Quota
}
type Change struct {
	RequestID string
	Profile   Profile
}
type receipt struct {
	Hash    string
	Version int64
}

func (p Profile) allows(a control.Identity) bool {
	for _, m := range p.Members {
		if m.Subject == a.Subject {
			return !m.Disabled && m.Role == a.Role
		}
	}
	return !p.Enforced
}

func authorize(p Profile, err error, a control.Identity) error {
	if errors.Is(err, store.Missing) {
		return nil
	}
	if err != nil {
		return err
	}
	if !p.allows(a) {
		return model.Fail(403, "membership-denied")
	}
	return nil
}
func Allowed(ctx context.Context, db store.Backend, a control.Identity) error {
	p, err := store.Get[Profile](ctx, db, "project/"+platform.Domain(a))
	return authorize(p, err, a)
}
func Check(tx *store.Tx, a control.Identity) error {
	var p Profile
	err := tx.Read("project/"+platform.Domain(a), &p)
	return authorize(p, err, a)
}

func ValidRole(role string) bool {
	return slices.Contains([]string{"operator", "auditor", "approver", "automation", "executor", "observer", "sre"}, role)
}
func (p Profile) valid(a control.Identity) bool {
	for _, v := range []string{p.Organization, p.Project} {
		if strings.TrimSpace(v) == "" || utf8.RuneCountInString(v) > 80 || strings.IndexFunc(v, unicode.IsControl) >= 0 {
			return false
		}
	}
	q := p.Quota
	if len(p.Members) > 512 || q.GPUs < 0 || q.GPUs > 1e8 || q.RPS < 0 || q.RPS > 1e9 || q.InFlight < 0 || q.InFlight > 1e9 || !p.allows(a) {
		return false
	}
	subjects, external := map[string]bool{}, map[string]bool{}
	for _, m := range p.Members {
		if !model.ID.MatchString(m.Subject) || subjects[m.Subject] || !ValidRole(m.Role) {
			return false
		}
		if m.External != "" && (external[m.External] || len(m.External) > 255 || strings.IndexFunc(m.External, unicode.IsControl) >= 0) {
			return false
		}
		subjects[m.Subject] = true
		external[m.External] = true
	}
	return true
}
func Usage(tx *store.Tx, domain string) (limits.Quota, error) {
	u, err := limits.Usage(tx, domain)
	if err != nil {
		return u, err
	}
	if err := tx.Read("used-gpus/"+domain, &u.GPUs); err != nil && !errors.Is(err, store.Missing) {
		return u, err
	}
	return u, nil
}

func Save(ctx context.Context, s *control.Service, a control.Identity, c Change) (int64, error) {
	if a.Role != "operator" {
		return 0, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(c.RequestID) || !c.Profile.valid(a) {
		return 0, model.Fail(400, "invalid-project")
	}
	d := platform.Domain(a)
	key := "project/" + d
	hash := model.Hash([]any{a.Subject, c})
	var version int64
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		if err := Check(tx, a); err != nil {
			return err
		}
		id := "project-receipts/" + d + c.RequestID
		var prev receipt
		if err := tx.Read(id, &prev); err == nil {
			if prev.Hash != hash {
				return model.Fail(409, "idempotency-conflict")
			}
			version = prev.Version
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		var current Profile
		if err := tx.Read(key, &current); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if current.Version != c.Profile.Version {
			return model.Fail(412, "stale-version")
		}
		used, err := Usage(tx, d)
		if err != nil {
			return err
		}
		p := c.Profile
		var cap Unit
		if err := tx.Read("directory-cap/"+d, &cap); err == nil {
			if !p.Enforced || p.Project != cap.Name || p.Organization != a.Tenant || !bounded(p.Quota) || !cap.Quota.Allows(p.Quota) {
				return model.Fail(409, "organization-budget")
			}
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		if !p.Quota.Allows(used) {
			return model.Fail(409, "quota-in-use")
		}
		version = p.Version + 1
		p.Version = version
		tx.Put(key, p)
		tx.Put("quota/"+d, p.Quota)
		tx.Put(id, receipt{hash, version})
		tx.Put("project-audit/"+d+c.RequestID, struct {
			Actor         string
			At            int64
			Before, After Profile
		}{a.Subject, s.Now().Unix(), current, p})
		return nil
	})
	return version, err
}
