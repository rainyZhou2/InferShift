package main

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"fmt"
	"infershift/internal/escrow"
	"infershift/internal/model"
	"infershift/internal/store"
	"time"
)

func transfer(ctx context.Context, db store.Backend, c config, dir, path, mode string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if !model.ID.MatchString(c.Cell) {
		return model.Fail(400, "cell-required")
	}
	if mode == "share-import" {
		var batch escrow.Batch
		if err := read(path, &batch); err == nil {
			return escrow.ImportBatch(ctx, db, c.Cell, batch)
		}
		var proof escrow.Transfer
		if err := read(path, &proof); err != nil {
			return err
		}
		return escrow.Import(ctx, db, c.Cell, proof)
	}
	key, err := keyFile[ed25519.PrivateKey](dir+"/transfer.key", x509.ParsePKCS8PrivateKey)
	if err != nil {
		return err
	}
	if mode == "share-init" {
		var m escrow.Manifest
		if err := read(path, &m); err != nil {
			return err
		}
		if !m.Members[c.Cell].Key.Equal(key.Public()) {
			return model.Fail(403, "invalid-transfer-key")
		}
		if err := escrow.Initialize(ctx, db, c.Cell, m); err != nil {
			return err
		}
		fmt.Println(model.Hash(m))
		return nil
	}
	var moves []escrow.Move
	if err := read(path, &moves); err == nil {
		proof, err := escrow.ExportBatch(ctx, db, c.Cell, moves, key)
		if err == nil {
			fmt.Println(string(model.Canonical(proof)))
		}
		return err
	}
	var cmd escrow.Move
	if err := read(path, &cmd); err != nil {
		return err
	}
	proof, err := escrow.Export(ctx, db, c.Cell, cmd, key)
	if err == nil {
		fmt.Println(string(model.Canonical(proof)))
	}
	return err
}
