package authority

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"reflect"
	"testing"

	"infershift/internal/model"
)

func TestAtomicGrantRequirements(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	l := model.Limit{Pool: "pool", Ingress: "gw", Class: "chat", RPS: 1, InFlight: 1, Bottleneck: "LINK"}
	p := Payload{Atomic: model.Hash("manifest"), RequireProof: true, LeaseUntil: 106, ID: "id", Scope: "chat", Issuer: "controller", Audience: "gw", Trust: 1, Epoch: 1, Seq: 1, Plan: model.Hash("plan"), Resources: model.Hash("resources"), Commit: model.Hash("commit"), Config: "base", From: "1970-01-01T00:01:35Z", Until: "1970-01-01T00:02:20Z", Limits: []model.Limit{l}, KeyID: "key"}
	if !p.Sign(key).Verify(pub) {
		t.Fatal("valid atomic grant rejected")
	}
	for _, change := range []func(*Payload){
		func(p *Payload) { p.Atomic = "partial" },
		func(p *Payload) { p.RequireProof = false },
		func(p *Payload) { p.LeaseUntil = 0 },
		func(p *Payload) { p.Limits[0].RPS, p.Limits[0].InFlight = 0, 0 },
	} {
		bad := p
		bad.Limits = []model.Limit{l}
		change(&bad)
		if bad.Sign(key).Verify(pub) {
			t.Fatal("invalid signed grant accepted")
		}
	}
	p.Atomic = ""
	p.LeaseUntil = 0
	p.Limits[0].RPS, p.Limits[0].InFlight = 0, 0
	stop := p.Sign(key)
	if !stop.Verify(pub) || bytes.Contains(model.Canonical(stop), []byte(`"atomic"`)) {
		t.Fatal("stop requires legacy wire shape")
	}
}

func TestPermitCanonicalSignatureAndValidation(t *testing.T) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	p := Permit{Group: model.Hash("group"), Plan: model.Hash("plan"), Resources: model.Hash("quota"), Atomic: model.Hash("shards"), Trust: 1, Until: 105}.Sign(key)
	var round Permit
	if err := model.Decode(model.Canonical(p), &round); err != nil || p != round || !round.Verify(pub) || p.Sign(key) != p {
		t.Fatal("permit round trip", err)
	}
	sig, err := base64.RawURLEncoding.Strict().DecodeString(p.Signature)
	body := model.Canonical(map[string]any{"Group": p.Group, "Plan": p.Plan, "Resources": p.Resources, "Atomic": p.Atomic, "Trust": p.Trust, "Until": p.Until})
	if err != nil || !ed25519.Verify(pub, append([]byte("InferShift/Permit/v1\x00"), body...), sig) ||
		ed25519.Verify(pub, append([]byte("InferShift/Grant/v1\x00"), body...), sig) {
		t.Fatal("wrong signature domain")
	}
	for _, change := range []func(*Permit){
		func(p *Permit) { p.Group = "" },
		func(p *Permit) { p.Plan = "bad" },
		func(p *Permit) { p.Resources = "" },
		func(p *Permit) { p.Atomic = "" },
		func(p *Permit) { p.Trust = 0 },
		func(p *Permit) { p.Trust = model.MaxInt + 1 },
		func(p *Permit) { p.Until = 0 },
		func(p *Permit) { p.Until = model.MaxInt + 1 },
	} {
		bad := p
		change(&bad)
		if bad.Sign(key).Verify(pub) {
			t.Fatal("malformed permit accepted")
		}
	}
	p.Until++
	if p.Verify(pub) || p.Verify(nil) {
		t.Fatal("tampered permit accepted")
	}
}

func TestGrantVerifierBindsKeyPayloadAndSignature(t *testing.T) {
	pub, key, _ := ed25519.GenerateKey(nil)
	other, _, _ := ed25519.GenerateKey(nil)
	l := model.Limit{Pool: "pool", Ingress: "gw", Class: "chat", RPS: 1, InFlight: 1, Bottleneck: "LINK"}
	p := Payload{Atomic: model.Hash("manifest"), RequireProof: true, LeaseUntil: 106, ID: "id", Scope: "chat", Issuer: "controller", Audience: "gw", Trust: 1, Epoch: 1, Seq: 1, Plan: model.Hash("plan"), Resources: model.Hash("resources"), Commit: model.Hash("commit"), Config: "base", From: "1970-01-01T00:01:35Z", Until: "1970-01-01T00:02:20Z", Limits: []model.Limit{l}, KeyID: "key"}
	g := p.Sign(key)
	var v GrantVerifier
	if !v.Verify(pub, g) || !v.Verify(pub, g) || v.Verify(other, g) || v.Verify(nil, g) {
		t.Fatal("incorrect public key binding")
	}
	g.Limits[0].RPS++
	if v.Verify(pub, g) {
		t.Fatal("aliased limit reused")
	}
	g.Limits[0] = l
	bad := g
	bad.Signature = ""
	if v.Verify(pub, bad) {
		t.Fatal("signature changed")
	}
	bad = g
	bad.Epoch++
	if v.Verify(pub, bad) {
		t.Fatal("epoch changed")
	}
	bad = g
	bad.RequireProof = false
	if v.Verify(pub, bad.Payload.Sign(key)) {
		t.Fatal("invalid signed shape")
	}
	for range 8 {
		t.Run("concurrent", func(t *testing.T) {
			t.Parallel()
			for range 50 {
				if !v.Verify(pub, g) || v.Verify(pub, bad) {
					t.Fatal("shared verification")
				}
			}
		})
	}
}

func TestCanonicalRenewalDigests(t *testing.T) {
	if reflect.TypeOf(Payload{}).NumField()+1 != reflect.TypeOf(orderedGrant{}).NumField() || reflect.TypeOf(Grant{}).NumField() != 2 || reflect.TypeOf(model.Limit{}).NumField() != reflect.TypeOf(orderedLimit{}).NumField() {
		t.Fatal("update ordered grant encoding for new wire fields")
	}
	l := model.Limit{Pool: "pool", Class: "chat", Ingress: "gw", RPS: 3, InFlight: 4, Burst: 5, Retry: 2, Bottleneck: "LINK"}
	p := Payload{Atomic: "atomic", LeaseUntil: 30, RequireProof: true, ID: "id", Scope: "scope", Issuer: "issuer", Audience: "gw", Trust: 1, Epoch: 2, Seq: 3, Plan: "plan", Resources: "resources", Commit: "proof", Config: "v1", From: "from", Until: "until", Limits: []model.Limit{l}, KeyID: "key"}
	commands := []Payload{p, {}, {Limits: []model.Limit{}}, {Limits: []model.Limit{l, l}, ID: "<>&\u2028"}}
	for _, q := range commands {
		for _, sig := range []string{"", "signed"} {
			g := Grant{q, sig}
			if g.Digest() != model.Hash(g) {
				t.Fatal("grant wire digest changed", q)
			}
		}
	}
	for _, list := range [][]Payload{commands, nil, {}} {
		if CommandsDigest(list) != model.Hash(list) {
			t.Fatal("command wire digest changed")
		}
	}
}
