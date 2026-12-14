package authority

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"reflect"
	"sync"
)

// Equal compares every field, including the ordered limits, without building
// two canonical JSON trees. Missing and empty limits remain distinct.
func (p Payload) Equal(other Payload) bool { return reflect.DeepEqual(p, other) }

// GrantVerifier remembers only the time-independent result of Grant.Verify.
// The owner must still check its current trust, route bounds, clock, fencing,
// lease and permit for every operation. Never share it between processes.
type GrantVerifier struct {
	mu       sync.Mutex
	verified map[verification]struct{}
	fifo     []verification
	next     int
}

type verification struct {
	key  [ed25519.PublicKeySize]byte
	body [sha256.Size]byte
}

// Keep two full generations without retaining grants or their backing slices.
const verificationCapacity = 8192

func (v *GrantVerifier) Verify(key ed25519.PublicKey, g Grant) bool {
	if len(key) != ed25519.PublicKeySize || len(g.Limits) != 1 {
		return false
	}
	// Local identity only. Include the signature as well as the entire payload.
	// Wire signatures are still verified over the canonical, domain-separated bytes.
	body, err := json.Marshal(g)
	if err != nil {
		return false
	}
	k := verification{[ed25519.PublicKeySize]byte(key), sha256.Sum256(body)}
	v.mu.Lock()
	_, ok := v.verified[k]
	v.mu.Unlock()
	if ok {
		return true
	}
	if !g.Verify(key) {
		return false
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if _, ok := v.verified[k]; ok {
		return true
	}
	if v.verified == nil {
		v.verified = make(map[verification]struct{})
	}
	if len(v.fifo) == verificationCapacity {
		delete(v.verified, v.fifo[v.next])
		v.fifo[v.next] = k
		v.next = (v.next + 1) % verificationCapacity
	} else {
		v.fifo = append(v.fifo, k)
	}
	v.verified[k] = struct{}{}
	return true
}
