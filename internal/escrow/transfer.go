package escrow

import (
	"context"
	"crypto/ed25519"
	"errors"

	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

type Member struct {
	Units int64
	Key   ed25519.PublicKey
}
type Manifest struct {
	Resource     string
	Epoch, Total int64
	Members      map[string]Member
}
type local struct {
	Cell     string
	Manifest Manifest
}
type Move struct {
	ID, Resource, Partition, From, To string
	Units                             int64
}
type Transfer struct {
	Batch     string `json:",omitempty"`
	Move      Move
	Signature []byte
}

func (m Move) bytes() []byte { return append([]byte("InferShift/Share/v1\x00"), model.Canonical(m)...) }
func (m Move) valid() bool {
	return model.ID.MatchString(m.ID) && model.ID.MatchString(m.From) && model.ID.MatchString(m.To) && m.From != m.To && model.Digest.MatchString(m.Partition) && model.ID.MatchString(m.Resource) && m.Units > 0 && m.Units <= model.MaxInt
}
func (m Manifest) valid() bool {
	if !model.ID.MatchString(m.Resource) || m.Total < 1 || m.Total > model.MaxInt || m.Epoch < 1 || len(m.Members) < 2 || len(m.Members) > 256 {
		return false
	}
	remaining := m.Total
	seen := map[string]bool{}
	for name, v := range m.Members {
		if !model.ID.MatchString(name) || v.Units < 0 || v.Units > remaining || len(v.Key) != ed25519.PublicKeySize || seen[string(v.Key)] {
			return false
		}
		seen[string(v.Key)] = true
		remaining -= v.Units
	}
	return remaining == 0
}
func Initialize(ctx context.Context, db store.Backend, cell string, m Manifest) error {
	item, ok := m.Members[cell]
	if !ok || !m.valid() {
		return model.Fail(400, "invalid-partition")
	}
	return store.Update(ctx, db, func(tx *store.Tx) error {
		key := "escrow/manifest/" + m.Resource
		var old local
		v := local{cell, m}
		if err := tx.Read(key, &old); err == nil {
			if model.Hash(old) != model.Hash(v) {
				return model.Fail(409, "partition-conflict")
			}
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		var budget planner.Budget
		k := "ledger/" + m.Resource
		if err := tx.Read(k, &budget); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if budget.Partition != "" || budget.Used != 0 {
			return model.Fail(409, "not-drained")
		}
		budget.Partition = model.Hash(m)
		budget.Share = item.Units
		tx.Put(k, budget)
		tx.Put(key, v)
		return nil
	})
}

func Export(ctx context.Context, db store.Backend, cell string, x Move, key ed25519.PrivateKey) (Transfer, error) {
	if cell != x.From || !x.valid() || len(key) != ed25519.PrivateKeySize {
		return Transfer{}, model.Fail(400, "invalid-transfer")
	}
	if err := apply(ctx, db, cell, x, key.Public().(ed25519.PublicKey), nil); err != nil {
		return Transfer{}, err
	}
	return Transfer{Move: x, Signature: ed25519.Sign(key, x.bytes())}, nil
}
func Import(ctx context.Context, db store.Backend, cell string, v Transfer) error {
	if v.Batch != "" || cell != v.Move.To || !v.Move.valid() || len(v.Signature) != ed25519.SignatureSize {
		return model.Fail(400, "invalid-transfer")
	}
	return apply(ctx, db, cell, v.Move, nil, v.Signature)
}
func apply(ctx context.Context, db store.Backend, cell string, x Move, signer ed25519.PublicKey, sig []byte) error {
	return store.Update(ctx, db, func(tx *store.Tx) error {
		return post(tx, cell, x, signer, sig, x.bytes(), "")
	})
}
func post(tx *store.Tx, cell string, x Move, signer ed25519.PublicKey, sig, message []byte, batch string) error {
	var l local
	var b planner.Budget
	k := "ledger/" + x.Resource
	if err := tx.Read("escrow/manifest/"+x.Resource, &l); err != nil {
		return err
	}
	if err := tx.Read(k, &b); err != nil {
		return err
	}
	m := l.Manifest
	pub := m.Members[x.From].Key
	if l.Cell != cell || model.Hash(m) != x.Partition || b.Partition != x.Partition || len(pub) != ed25519.PublicKeySize || len(m.Members[x.To].Key) != ed25519.PublicKeySize || b.Share > m.Total || b.Used < 0 || b.Share < b.Used {
		return model.Fail(409, "partition-conflict")
	}
	if cell == x.From && batch == "" && !pub.Equal(signer) || (batch != "" || cell == x.To) && !ed25519.Verify(pub, message, sig) {
		return model.Fail(403, "invalid-transfer-key")
	}
	audit := "escrow/transfer/" + x.Resource + "/" + x.From + "/" + x.ID
	var old Transfer
	if err := tx.Read(audit, &old); err == nil {
		if old.Move != x || old.Batch != batch {
			return model.Fail(409, "idempotency-conflict")
		}
		return nil
	} else if !errors.Is(err, store.Missing) {
		return err
	}
	if cell == x.From {
		if x.Units > b.Share-b.Used {
			return model.Fail(409, "insufficient-free-share")
		}
		b.Share -= x.Units
	} else {
		if x.Units > m.Total-b.Share {
			return model.Fail(409, "share-overflow")
		}
		b.Share += x.Units
	}
	tx.Put(k, b)
	tx.Put(audit, Transfer{Move: x, Signature: sig, Batch: batch})
	return nil
}
