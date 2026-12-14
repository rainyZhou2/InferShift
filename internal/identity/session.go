package identity

import (
	"context"
	"errors"
	"fmt"
	"infershift/internal/governance"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
	"net/http"
	"net/url"
	"time"
)

func (p *Provider) start(w http.ResponseWriter, r *http.Request) error {
	cert := governance.Certificate(r)
	if cert == "" {
		return model.Fail(401, "certificate-required")
	}
	state, secret := model.NewID(), model.NewID()
	val := challenge{model.NewID() + model.NewID(), model.NewID(), cert, bind(secret), p.service.Now().Unix() + 300}
	err := p.persist(r.Context(), "challenge/"+state, val, val.Expires)
	if err != nil {
		return err
	}
	cookie(w, loginCookie, secret, 300)
	args := url.Values{"state": {state}, "response_type": {"code"}, "client_id": {p.ClientID}, "scope": {"openid"}, "redirect_uri": {p.RedirectURL}, "nonce": {val.Nonce}, "code_challenge": {bind(val.Verifier)}, "code_challenge_method": {"S256"}}
	http.Redirect(w, r, p.AuthorizeURL+"?"+args.Encode(), http.StatusFound)
	return nil
}
func (p *Provider) persist(ctx context.Context, key string, value any, until int64) error {
	return store.Update(ctx, p.service.DB, func(tx *store.Tx) error {
		tx.Put(key, value)
		tx.Put(fmt.Sprintf("identity-expiry/%016d/%s", until, key), key)
		return nil
	})
}
func (p *Provider) callback(w http.ResponseWriter, r *http.Request) error {
	args, queryErr := url.ParseQuery(r.URL.RawQuery)
	state, code := args.Get("state"), args.Get("code")
	b, err := r.Cookie(loginCookie)
	denied := model.Fail(401, "oidc-denied")
	if queryErr != nil || args.Has("error") || args.Has("iss") && (len(args["iss"]) != 1 || args.Get("iss") != p.Issuer) ||
		err != nil || len(state) != 32 || !model.ID.MatchString(state) || code == "" || len(code) > 4096 ||
		len(args["state"]) != 1 || len(args["code"]) != 1 {
		return denied
	}
	var c challenge
	key := "challenge/" + state
	err = store.Update(r.Context(), p.service.DB, func(tx *store.Tx) error {
		if tx.Read(key, &c) != nil || c.Binding != bind(b.Value) || c.Expires <= p.service.Now().Unix() || c.Certificate != governance.Certificate(r) {
			return denied
		}
		tx.Delete(key)
		return nil
	})
	if err != nil {
		return err
	}
	cookie(w, loginCookie, "", -1)
	id, err := p.exchange(r.Context(), code, c.Verifier)
	if err != nil {
		return denied
	}
	v, err := p.verify(r.Context(), id, c.Nonce)
	if err != nil {
		return err
	}
	v.Certificate = c.Certificate
	secret := model.NewID() + model.NewID()
	if err := p.persist(r.Context(), "session/"+bind(secret), v, v.Expires); err != nil {
		return err
	}
	cookie(w, sessionCookie, secret, int(max(1, v.Expires-p.service.Now().Unix())))
	http.Redirect(w, r, "/", http.StatusSeeOther)
	return nil
}

func (p *Provider) Read(tx *store.Tx, r *http.Request) (actor session, err error) {
	deny := model.Fail(401, "unauthorized")
	c, e := r.Cookie(sessionCookie)
	if e != nil || r.Header.Get("X-InferShift") != "console" {
		return actor, deny
	}
	if tx.Read("session/"+bind(c.Value), &actor) != nil || actor.Certificate != governance.Certificate(r) || actor.Expires <= p.service.Now().Unix() {
		return actor, deny
	}
	var profile governance.Profile
	if tx.Read("project/"+platform.Domain(actor.Actor), &profile) != nil {
		return actor, deny
	}
	for _, m := range profile.Members {
		if actor.Actor.Tenant == p.Tenant && actor.Actor.Scope == p.Scope && p.trusts(m) && m.Subject == actor.Actor.Subject && m.External == actor.External && !m.Disabled && m.Role == actor.Actor.Role {
			return actor, nil
		}
	}
	return actor, deny
}
func (p *Provider) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /auth/config", func(w http.ResponseWriter, r *http.Request) { transport.JSON(w, 200, struct{ OIDC bool }{p != nil}) })
	if p == nil {
		return
	}
	for route, fn := range map[string]func(http.ResponseWriter, *http.Request) error{"GET /auth/start": p.start, "GET /auth/callback": p.callback, "POST /auth/logout": p.logout} {
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), 7*time.Second)
			defer cancel()
			w.Header().Set("Cache-Control", "no-store")
			if err := fn(w, r.WithContext(ctx)); err != nil {
				transport.Error(w, "", err)
			}
		})
	}
}
func (p *Provider) logout(w http.ResponseWriter, r *http.Request) error {
	if r.Header.Get("X-InferShift") != "console" {
		return model.Fail(403, "forbidden")
	}
	c, err := r.Cookie(sessionCookie)
	if err == nil {
		if err := store.Update(r.Context(), p.service.DB, func(tx *store.Tx) error { tx.Delete("session/" + bind(c.Value)); return nil }); err != nil {
			return err
		}
	}
	cookie(w, sessionCookie, "", -1)
	w.WriteHeader(204)
	return nil
}
func (p *Provider) Cleanup(ctx context.Context) error {
	keys, err := p.service.DB.Scan(ctx, "identity-expiry/", "", 128)
	if err != nil {
		return err
	}
	until := fmt.Sprintf("identity-expiry/%016d/", p.service.Now().Unix()+1)
	for _, k := range keys {
		if k >= until {
			break
		}
		if err := store.Update(ctx, p.service.DB, func(tx *store.Tx) error {
			var key string
			if err := tx.Read(k, &key); errors.Is(err, store.Missing) {
				return nil
			} else if err != nil {
				return err
			}
			tx.Delete(key)
			tx.Delete(k)
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
