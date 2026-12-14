package governance

import (
	"errors"
	"fmt"
	"infershift/internal/control"
	"infershift/internal/limits"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
	"net/http"
)

type View struct {
	OrganizationCap   *limits.Quota `json:",omitempty"`
	Profile           Profile
	Usage             limits.Quota
	Credentials       []Credential
	Certificate, Next string
}

func Certificate(r *http.Request) string {
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
		return ""
	}
	return Fingerprint(r.TLS.VerifiedChains[0][0].Raw)
}
func readView(r *http.Request, s *control.Service, a control.Identity) (View, error) {
	v := View{Certificate: Certificate(r), Credentials: []Credential{}}
	if a.Role != "operator" && a.Role != "auditor" {
		return v, model.Fail(403, "forbidden")
	}
	d := platform.Domain(a)
	ctx := r.Context()
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		var p Profile
		if err := tx.Read("project/"+d, &p); errors.Is(err, store.Missing) {
			p = Profile{Organization: a.Tenant, Project: a.Scope, Members: []Member{{Subject: a.Subject, Role: a.Role}}}
		} else if err != nil {
			return err
		}
		v.Profile = p
		var cap Unit
		if err := tx.Read("directory-cap/"+d, &cap); err == nil {
			v.OrganizationCap = &cap.Quota
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		var err error
		v.Usage, err = Usage(tx, d)
		return err
	})
	if err != nil {
		return v, err
	}
	prefix := "key/" + d
	after := r.URL.Query().Get("after")
	if id := r.URL.Query().Get("credential"); id != "" {
		if !model.ID.MatchString(id) || after != "" {
			return v, model.Fail(400, "invalid-id")
		}
		key, err := store.Get[Credential](ctx, s.DB, prefix+id)
		if errors.Is(err, store.Missing) {
			return v, nil
		}
		if err != nil {
			return v, err
		}
		v.Credentials = append(v.Credentials, key)
		return v, nil
	}
	if after != "" {
		if !model.ID.MatchString(after) {
			return v, model.Fail(400, "invalid-cursor")
		}
		after = prefix + after
	}
	keys, err := s.DB.Scan(ctx, prefix, after, 51)
	if err != nil {
		return v, err
	}
	if len(keys) > 50 {
		keys = keys[:50]
		v.Next = keys[49][len(prefix):]
	}
	rows, err := store.Many[Credential](ctx, s.DB, "", keys)
	if err != nil {
		return v, err
	}
	for _, key := range keys {
		if key, ok := rows[key]; ok {
			v.Credentials = append(v.Credentials, key)
		}
	}
	return v, nil
}

func Register(mux *http.ServeMux, s *control.Service) {
	registerDirectory(mux, s)
	mux.HandleFunc("GET /v1/access", func(w http.ResponseWriter, r *http.Request) {
		out, err := readView(r, s, platform.Identity(r))
		if err != nil {
			transport.Error(w, "", err)
			return
		}
		transport.JSON(w, 200, out)
	})
	mux.HandleFunc("POST /v1/access", func(w http.ResponseWriter, r *http.Request) {
		var cmd Change
		id := r.Header.Get("Idempotency-Key")
		if err := transport.Body(w, r, &cmd); err != nil {
			transport.Error(w, id, err)
			return
		}
		if cmd.RequestID != id || len(r.Header.Values("If-Match")) != 1 || r.Header.Get("If-Match") != fmt.Sprintf("%q", fmt.Sprint(cmd.Profile.Version)) {
			transport.Error(w, id, model.Fail(412, "stale-version"))
			return
		}
		v, err := Save(r.Context(), s, platform.Identity(r), cmd)
		if err != nil {
			transport.Error(w, id, err)
			return
		}
		transport.JSON(w, 200, struct{ Version int64 }{v})
	})
	mux.HandleFunc("POST /v1/access/keys", func(w http.ResponseWriter, r *http.Request) {
		var cmd KeyChange
		id := r.Header.Get("Idempotency-Key")
		if err := transport.Body(w, r, &cmd); err != nil {
			transport.Error(w, id, err)
			return
		}
		if id != cmd.RequestID {
			transport.Error(w, id, model.Fail(400, "key-mismatch"))
			return
		}
		if err := ChangeKey(r.Context(), s, platform.Identity(r), cmd); err != nil {
			transport.Error(w, id, err)
			return
		}
		transport.JSON(w, 200, struct{ ID string }{cmd.ID})
	})
}
