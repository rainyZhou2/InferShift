package platform

import (
	"context"
	"net/http"

	"infershift/internal/control"
	"infershift/internal/limits"
	"infershift/internal/store"
)

const RoutingTTL int64 = 8

type Target struct {
	TokenizerDigest                                        string `json:",omitempty"`
	ID, Cluster, Pool, Model, Engine, Zone, Stage, Version string
	GPUs, MemoryMiB, Ready, Weight, Revision, Until        int64
}
type Quota = limits.Quota

func Limits(tx *store.Tx, domain string) (Quota, error) { return limits.Read(tx, domain) }

type sessionKey struct{}
type session struct {
	actor control.Identity
	lab   bool
}

func With(r *http.Request, a control.Identity, lab bool) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), sessionKey{}, session{a, lab}))
}
func Identity(r *http.Request) control.Identity {
	v, _ := r.Context().Value(sessionKey{}).(session)
	return v.actor
}
func Lab(r *http.Request) bool {
	v, _ := r.Context().Value(sessionKey{}).(session)
	return v.lab
}
func Domain(a control.Identity) string { return a.Tenant + "/" + a.Scope + "/" }
