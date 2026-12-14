package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"

	"infershift/internal/model"
)

func VerifyFiles(ctx context.Context, dir, weights, tokenizer string) error {
	for _, file := range []struct{ name, digest string }{{"weights", weights}, {"tokenizer", tokenizer}} {
		if !model.Digest.MatchString(file.digest) {
			return errors.New("invalid artifact digest")
		}
		if err := verifyFile(ctx, filepath.Join(dir, file.name), file.digest); err != nil {
			return err
		}
	}
	return nil
}

func verifyFile(ctx context.Context, path, digest string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return errors.New("invalid artifact file")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	for {
		if err = ctx.Err(); err != nil {
			return err
		}
		n, err := f.Read(buf)
		h.Write(buf[:n])
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
	}
	if "sha256:"+hex.EncodeToString(h.Sum(nil)) != digest {
		return errors.New("model file digest mismatch")
	}
	return nil
}
