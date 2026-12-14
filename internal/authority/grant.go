package authority

import (
	"crypto/ed25519"
	"encoding/base64"
	"slices"
	"time"

	"infershift/internal/model"
)

const (
	LeaseSec int64 = 8
	MaxBatch       = 32
)

type Lease struct {
	Ingress, Route, Digest, Group string
	Until                         int64
}

type Payload struct {
	Atomic       string        `json:"atomic,omitempty"`
	LeaseUntil   int64         `json:"leaseUntil,omitempty"`
	RequireProof bool          `json:"requireProof,omitempty"`
	ID           string        `json:"grantId"`
	Scope        string        `json:"scope"`
	Issuer       string        `json:"issuer"`
	Audience     string        `json:"audience"`
	Trust        int64         `json:"trustGeneration"`
	Epoch        int64         `json:"ownerEpoch"`
	Seq          int64         `json:"grantSeq"`
	Plan         string        `json:"planDigest"`
	Resources    string        `json:"resourceSetDigest"`
	Commit       string        `json:"commitProof"`
	Config       string        `json:"configVersion"`
	From         string        `json:"notBefore"`
	Until        string        `json:"expiresAt"`
	Limits       []model.Limit `json:"limits"`
	KeyID        string        `json:"keyId"`
}

type Grant struct {
	Payload
	Signature string `json:"signature"`
}

func (p Payload) bytes() []byte {
	return append([]byte("InferShift/Grant/v1\x00"), model.Canonical(p)...)
}

func (p Payload) Sign(key ed25519.PrivateKey) Grant {
	return Grant{p, base64.RawURLEncoding.EncodeToString(ed25519.Sign(key, p.bytes()))}
}

func (p Payload) Compare(old Payload) int {
	return slices.Compare([]int64{p.Trust, p.Epoch, p.Seq}, []int64{old.Trust, old.Epoch, old.Seq})
}

func (g Grant) Verify(key ed25519.PublicKey) bool {
	sig, err := base64.RawURLEncoding.Strict().DecodeString(g.Signature)
	if err != nil || len(key) != ed25519.PublicKeySize || !ed25519.Verify(key, g.bytes(), sig) {
		return false
	}
	for _, v := range []string{g.ID, g.Scope, g.Issuer, g.Audience, g.Config, g.KeyID} {
		if !model.ID.MatchString(v) {
			return false
		}
	}
	for _, v := range []string{g.Plan, g.Resources, g.Commit} {
		if !model.Digest.MatchString(v) {
			return false
		}
	}
	if g.LeaseUntil < 0 || g.LeaseUntil > model.MaxInt || len(g.Limits) != 1 || g.Trust <= 0 || g.Epoch <= 0 || g.Seq <= 0 {
		return false
	}
	l := g.Limits[0]
	if g.Atomic != "" && (!model.Digest.MatchString(g.Atomic) || g.LeaseUntil == 0 || !g.RequireProof || l.RPS <= 0 || l.InFlight <= 0) {
		return false
	}
	if !model.ID.MatchString(l.Pool) ||
		!model.ID.MatchString(l.Class) ||
		l.Ingress != g.Audience ||
		l.Burst != 0 ||
		l.Retry > l.RPS ||
		l.RPS > 1e7 ||
		l.RPS == 0 != (l.InFlight == 0) {
		return false
	}
	start, err := time.Parse(time.RFC3339, g.From)
	if err != nil {
		return false
	}
	end, err := time.Parse(time.RFC3339, g.Until)
	return err == nil &&
		end.After(start) &&
		end.Sub(start) <= time.Hour+time.Minute &&
		slices.Contains([]string{"PREFILL", "DECODE", "LINK", "KV", "POLICY", "JOINT"}, l.Bottleneck)
}

type Receipt struct {
	Group                        string `json:",omitempty"`
	Accepted, Completed, Settled int64  `json:",omitempty"`
	LeaseUntil                   int64  `json:",omitempty"`
	Digest                       string
	Limit                        model.Limit
	Frozen, Drained              bool
	Active                       int64
}

func (r Receipt) Matches(g Grant) bool {
	return r.Digest == g.Digest() && r.Limit == g.Limits[0] && !r.Frozen
}
