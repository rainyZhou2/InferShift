package escrow

import (
	"context"
	"crypto/ed25519"
	"errors"
	"infershift/internal/model"
	"infershift/internal/store"
)

type Batch struct {
	Moves     []Move
	Signature []byte
}

func batchMessage(moves []Move) []byte {
	return append([]byte("InferShift/Batch/v1\x00"), model.Canonical(moves)...)
}
func ExportBatch(ctx context.Context, db store.Backend, cell string, moves []Move, sk ed25519.PrivateKey) (Batch, error) {
	if len(sk) != ed25519.PrivateKeySize {
		return Batch{}, model.Fail(400, "invalid-transfer-key")
	}
	v := Batch{moves, ed25519.Sign(sk, batchMessage(moves))}
	if err := postBatch(ctx, db, cell, v, true); err != nil {
		return Batch{}, err
	}
	return v, nil
}
func ImportBatch(ctx context.Context, db store.Backend, cell string, v Batch) error {
	return postBatch(ctx, db, cell, v, false)
}
func postBatch(ctx context.Context, db store.Backend, cell string, v Batch, export bool) error {
	invalid := model.Fail(400, "invalid-transfer-batch")
	if len(v.Moves) < 2 || len(v.Moves) > 32 || len(v.Signature) != ed25519.SignatureSize {
		return invalid
	}
	first := v.Moves[0]
	for i, x := range v.Moves {
		if !x.valid() || x.ID != first.ID || x.From != first.From || x.To != first.To || i > 0 && v.Moves[i-1].Resource >= x.Resource || export && cell != x.From || !export && cell != x.To {
			return invalid
		}
	}
	key := "escrow/batch/" + first.From + "/" + first.ID
	digest := model.Hash(v)
	message := batchMessage(v.Moves)
	return store.Update(ctx, db, func(tx *store.Tx) error {
		var old Batch
		if err := tx.Read(key, &old); err == nil {
			if model.Hash(old) != digest {
				return model.Fail(409, "idempotency-conflict")
			}
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		for _, x := range v.Moves {
			if err := post(tx, cell, x, nil, v.Signature, message, digest); err != nil {
				return err
			}
		}
		tx.Put(key, v)
		return nil
	})
}
