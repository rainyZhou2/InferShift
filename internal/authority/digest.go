package authority

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// Keep the signed JSON field names in lexical order so the standard encoder
// can emit the canonical representation in one pass. The generic canonical
// implementation remains the reference for wire compatibility tests.
type orderedLimit struct {
	Bottleneck string `json:"bottleneck"`
	Burst      int64  `json:"burstRequests"`
	RPS        int64  `json:"incrementRps"`
	Ingress    string `json:"ingress"`
	InFlight   int64  `json:"maxInFlight"`
	Pool       string `json:"pool"`
	Retry      int64  `json:"retryRps"`
	Class      string `json:"trafficClass"`
}

type orderedGrant struct {
	Atomic       string         `json:"atomic,omitempty"`
	Audience     string         `json:"audience"`
	Commit       string         `json:"commitProof"`
	Config       string         `json:"configVersion"`
	Until        string         `json:"expiresAt"`
	ID           string         `json:"grantId"`
	Seq          int64          `json:"grantSeq"`
	Issuer       string         `json:"issuer"`
	KeyID        string         `json:"keyId"`
	LeaseUntil   int64          `json:"leaseUntil,omitempty"`
	Limits       []orderedLimit `json:"limits"`
	From         string         `json:"notBefore"`
	Epoch        int64          `json:"ownerEpoch"`
	Plan         string         `json:"planDigest"`
	RequireProof bool           `json:"requireProof,omitempty"`
	Resources    string         `json:"resourceSetDigest"`
	Scope        string         `json:"scope"`
	Signature    *string        `json:"signature,omitempty"`
	Trust        int64          `json:"trustGeneration"`
}

func ordered(p Payload, sig *string) orderedGrant {
	var limits []orderedLimit
	if p.Limits != nil {
		limits = make([]orderedLimit, len(p.Limits))
		for i, l := range p.Limits {
			limits[i] = orderedLimit{l.Bottleneck, l.Burst, l.RPS, l.Ingress, l.InFlight, l.Pool, l.Retry, l.Class}
		}
	}
	return orderedGrant{p.Atomic, p.Audience, p.Commit, p.Config, p.Until, p.ID, p.Seq, p.Issuer, p.KeyID, p.LeaseUntil, limits, p.From, p.Epoch, p.Plan, p.RequireProof, p.Resources, p.Scope, sig, p.Trust}
}

func orderedDigest(v any) string {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		panic(err)
	}
	sum := sha256.Sum256(bytes.TrimSuffix(buf.Bytes(), []byte{'\n'}))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func (g Grant) Digest() string {
	return orderedDigest(ordered(g.Payload, &g.Signature))
}

func CommandsDigest(list []Payload) string {
	var commands []orderedGrant
	if list != nil {
		commands = make([]orderedGrant, len(list))
		for i, p := range list {
			commands[i] = ordered(p, nil)
		}
	}
	return orderedDigest(commands)
}
