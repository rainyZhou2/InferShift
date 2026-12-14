package engine

import (
	"context"
	"os"
	"testing"
)

func TestVerifyModelFilesChecksContentAndCancellation(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(dir+"/weights", []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+"/tokenizer", []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	w := "sha256:ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	tok := "sha256:9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
	if err := VerifyFiles(t.Context(), dir, w, tok); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if VerifyFiles(ctx, dir, w, tok) == nil {
		t.Fatal("ignored cancellation")
	}
	if VerifyFiles(t.Context(), dir, tok, w) == nil {
		t.Fatal("mixed artifacts")
	}
	if err := os.WriteFile(dir+"/weights", []byte("abd"), 0600); err != nil {
		t.Fatal(err)
	}
	if VerifyFiles(t.Context(), dir, w, tok) == nil {
		t.Fatal("accepted changed weights")
	}
}
