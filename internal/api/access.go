package api

import (
	"context"
	"infershift/internal/control"
	"infershift/internal/governance"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
	"net/http"
	"strings"
	"time"
)

func (s Server) session(r *http.Request) (control.Identity, func(*store.Tx) error, error) {
	var a control.Identity
	var err error
	var verify func(*store.Tx) error
	header := r.Header.Get("Authorization")
	switch {
	case strings.HasPrefix(header, "Bearer isk.") && len(r.Header.Values("Authorization")) == 1 && !s.Lab:
		token := strings.TrimPrefix(header, "Bearer ")
		cert := governance.Certificate(r)
		a, err = governance.ResolveKey(r.Context(), s.Service, token, cert)
		verify = func(tx *store.Tx) error { return governance.RecheckKey(tx, token, cert, a, s.Service.Now().Unix()) }
	case header == "" && s.OIDC != nil:
		verify = func(tx *store.Tx) error {
			session, e := s.OIDC.Read(tx, r)
			if e != nil {
				return e
			}
			if a.Subject != "" && a != session.Actor {
				return model.Fail(401, "unauthorized")
			}
			return nil
		}
		err = store.Update(r.Context(), s.Service.DB, func(tx *store.Tx) error {
			session, e := s.OIDC.Read(tx, r)
			a = session.Actor
			return e
		})
	default:
		a, err = s.Auth.Authenticate(r)
	}
	if err == nil {
		err = governance.Allowed(r.Context(), s.Service.DB, a)
	}
	return a, func(tx *store.Tx) error {
		if verify != nil {
			if err := verify(tx); err != nil {
				return err
			}
		}
		return governance.Check(tx, a)
	}, err
}
func (s Server) authenticated(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		timeout := 8 * time.Second
		if r.URL.Path == "/v1/stream" {
			timeout = 40 * time.Second
		}
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		r = r.WithContext(ctx)
		a, guard, err := s.session(r)
		id := r.Header.Get("Idempotency-Key")
		if err != nil {
			transport.Error(w, id, err)
			return
		}
		if r.Method == http.MethodPost {
			if len(r.Header.Values("Idempotency-Key")) != 1 || !model.ID.MatchString(id) {
				transport.Error(w, id, model.Fail(400, "invalid-key"))
				return
			}
			r = r.WithContext(store.Guarded(ctx, guard))
		}
		next.ServeHTTP(w, platform.With(r, a, s.Lab))
	})
}
