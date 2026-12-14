package governance

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"infershift/internal/control"
	"infershift/internal/limits"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
)

// Owner is the initial operator of a leaf. Directory authority never grants
// the caller access to a project's data or replaces its membership list.
type Unit struct {
	ID, Name, Parent, Owner string
	Quota                   limits.Quota
}
type Directory struct {
	Version int64
	Units   []Unit
}
type DirectoryChange struct {
	RequestID string
	Version   int64
	Unit      Unit
}

func owns(s *control.Service, a control.Identity) bool {
	return a.Role == "operator" && a.Subject != "" && s.DirectoryOwners[a.Tenant] == a.Scope+"/"+a.Subject
}
func directory(ctx context.Context, s *control.Service, a control.Identity) (Directory, error) {
	if !owns(s, a) {
		return Directory{}, model.Fail(403, "directory-denied")
	}
	d, err := store.Get[Directory](ctx, s.DB, "directory/"+a.Tenant)
	if errors.Is(err, store.Missing) {
		return Directory{Units: []Unit{}}, nil
	}
	return d, err
}
func bounded(q limits.Quota) bool {
	return min(q.GPUs, q.RPS, q.InFlight) > 0 && q.GPUs <= 1e8 && max(q.RPS, q.InFlight) <= 1e9
}
func (d Directory) valid() bool {
	if len(d.Units) > 256 {
		return false
	}
	byID := map[string]Unit{}
	totals := map[string]limits.Quota{}
	roots := 0
	for _, v := range d.Units {
		if !model.ID.MatchString(v.ID) || v.Owner != "" && !model.ID.MatchString(v.Owner) || byID[v.ID].ID != "" || strings.TrimSpace(v.Name) == "" || utf8.RuneCountInString(v.Name) > 80 || strings.IndexFunc(v.Name, unicode.IsControl) >= 0 || !bounded(v.Quota) {
			return false
		}
		byID[v.ID] = v
		if v.Parent == "" {
			if v.Owner != "" {
				return false
			}
			roots++
			continue
		}
		q := totals[v.Parent]
		q.GPUs += v.Quota.GPUs
		q.RPS += v.Quota.RPS
		q.InFlight += v.Quota.InFlight
		totals[v.Parent] = q
	}
	if roots != 1 {
		return false
	}
	for _, v := range d.Units {
		if !v.Quota.Allows(totals[v.ID]) {
			return false
		}
		for depth := 1; v.Parent != ""; depth++ {
			parent, ok := byID[v.Parent]
			if !ok || parent.Owner != "" || depth >= 8 {
				return false
			}
			v = parent
		}
	}
	return true
}

func syncLeaf(tx *store.Tx, a control.Identity, u Unit, create bool) error {
	d := a.Tenant + "/" + u.ID + "/"
	var p Profile
	err := tx.Read("project/"+d, &p)
	if create {
		if err == nil {
			return model.Fail(409, "existing-project")
		}
		if !errors.Is(err, store.Missing) {
			return err
		}
		p = Profile{Organization: a.Tenant, Project: u.Name, Enforced: true, Members: []Member{{Subject: u.Owner, Role: "operator"}}, Quota: u.Quota}
	} else {
		if err != nil {
			return err
		}
		p.Project = u.Name
		// A parent raising a cap must not undo a tighter local limit.
		p.Quota.GPUs = min(p.Quota.GPUs, u.Quota.GPUs)
		p.Quota.RPS = min(p.Quota.RPS, u.Quota.RPS)
		p.Quota.InFlight = min(p.Quota.InFlight, u.Quota.InFlight)
	}
	used, err := Usage(tx, d)
	if err != nil {
		return err
	}
	if !p.Quota.Allows(used) {
		return model.Fail(409, "quota-in-use")
	}
	p.Version++
	tx.Put("project/"+d, p)
	tx.Put("quota/"+d, p.Quota)
	tx.Put("directory-cap/"+d, u)
	return nil
}
func changeDirectory(ctx context.Context, s *control.Service, a control.Identity, c DirectoryChange) (int64, error) {
	if !owns(s, a) {
		return 0, model.Fail(403, "directory-denied")
	}
	if !model.ID.MatchString(c.RequestID) {
		return 0, model.Fail(400, "invalid-id")
	}
	k := "directory/" + a.Tenant
	op := "directory-receipts/" + a.Tenant + "/" + c.RequestID
	hash := model.Hash([]any{a, c})
	var version int64
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var prev receipt
		if err := tx.Read(op, &prev); err == nil {
			if prev.Hash != hash {
				return model.Fail(409, "idempotency-conflict")
			}
			version = prev.Version
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		var d Directory
		if err := tx.Read(k, &d); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if d.Version != c.Version {
			return model.Fail(412, "stale-version")
		}
		u := c.Unit
		i := slices.IndexFunc(d.Units, func(v Unit) bool { return v.ID == u.ID })
		if i < 0 {
			d.Units = append(d.Units, u)
		} else {
			if d.Units[i].Owner != u.Owner {
				return model.Fail(409, "immutable-project-binding")
			}
			d.Units[i] = u
		}
		if !d.valid() || u.Owner != "" && u.ID == a.Scope {
			return model.Fail(400, "invalid-directory")
		}
		if u.Owner != "" {
			if err := syncLeaf(tx, a, u, i < 0); err != nil {
				return err
			}
		}
		d.Version++
		version = d.Version
		tx.Put(k, d)
		tx.Put(op, receipt{hash, version})
		tx.Put("directory-events/"+a.Tenant+"/"+c.RequestID, struct {
			Actor  string
			At     int64
			Change DirectoryChange
		}{a.Subject, s.Now().Unix(), c})
		return nil
	})
	return version, err
}

func registerDirectory(mux *http.ServeMux, s *control.Service) {
	mux.HandleFunc("GET /v1/organization", func(w http.ResponseWriter, r *http.Request) {
		v, err := directory(r.Context(), s, platform.Identity(r))
		if err != nil {
			transport.Error(w, "", err)
			return
		}
		transport.JSON(w, 200, v)
	})
	mux.HandleFunc("POST /v1/organization", func(w http.ResponseWriter, r *http.Request) {
		var x DirectoryChange
		id := r.Header.Get("Idempotency-Key")
		if err := transport.Body(w, r, &x); err != nil {
			transport.Error(w, id, err)
			return
		}
		if x.RequestID != id || len(r.Header.Values("If-Match")) != 1 || r.Header.Get("If-Match") != fmt.Sprintf("\"%d\"", x.Version) {
			transport.Error(w, id, model.Fail(412, "stale-version"))
			return
		}
		n, err := changeDirectory(r.Context(), s, platform.Identity(r), x)
		if err != nil {
			transport.Error(w, id, err)
			return
		}
		transport.JSON(w, 200, struct{ Version int64 }{n})
	})
}
