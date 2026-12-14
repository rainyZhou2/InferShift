package authority

import (
	"crypto/ed25519"
	"encoding/base64"

	"infershift/internal/model"
)

// Permit binds admission to the group whose leases were confirmed together.
// Until is the exclusive Unix deadline in seconds.
type Permit struct {
	Group, Plan, Resources, Atomic string
	Trust, Until                   int64
	Signature                      string
}

func (p Permit) bytes() []byte {
	body := struct {
		Group, Plan, Resources, Atomic string
		Trust, Until                   int64
	}{p.Group, p.Plan, p.Resources, p.Atomic, p.Trust, p.Until}
	return append([]byte("InferShift/Permit/v1\x00"), model.Canonical(body)...)
}

func (p Permit) Sign(key ed25519.PrivateKey) Permit {
	p.Signature = base64.RawURLEncoding.EncodeToString(ed25519.Sign(key, p.bytes()))
	return p
}

func (p Permit) signature() []byte {
	if !model.Digest.MatchString(p.Group) || !model.Digest.MatchString(p.Plan) ||
		!model.Digest.MatchString(p.Resources) || !model.Digest.MatchString(p.Atomic) ||
		p.Trust <= 0 || p.Trust > model.MaxInt || p.Until <= 0 || p.Until > model.MaxInt ||
		len(p.Signature) != base64.RawURLEncoding.EncodedLen(ed25519.SignatureSize) {
		return nil
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(p.Signature)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return nil
	}
	return sig
}

// Valid checks the wire shape only. The gateway must also call Verify.
func (p Permit) Valid() bool { return p.signature() != nil }

func (p Permit) Verify(key ed25519.PublicKey) bool {
	sig := p.signature()
	return sig != nil && len(key) == ed25519.PublicKeySize && ed25519.Verify(key, p.bytes(), sig)
}

// Matches checks grant and lease binding. It does not verify the signature.
func (p Permit) Matches(grant Grant, group string, leaseUntil, now int64) bool {
	return grant.Atomic != "" && p.Atomic == grant.Atomic && p.Plan == grant.Plan &&
		p.Resources == grant.Resources && p.Trust == grant.Trust && p.Group == group &&
		p.Until <= leaseUntil && now < p.Until
}
