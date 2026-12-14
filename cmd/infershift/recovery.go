package main

import (
	"crypto/ed25519"
	"crypto/x509"
	"errors"
	"os"

	"infershift/internal/recovery"
)

func (c config) recovering() bool { return c.RecoveryReviewer != "" || c.RecoveryDigest != "" }

func (c config) verifyRecovery(mode, dir string, issuer ed25519.PublicKey) error {
	if !c.recovering() {
		return nil
	}
	reviewer, err := keyFile[ed25519.PublicKey](dir+"/reviewer.pub", x509.ParsePKIXPublicKey)
	if err != nil {
		return err
	}
	if issuer == nil {
		issuer, err = keyFile[ed25519.PublicKey](dir+"/issuer.pub", x509.ParsePKIXPublicKey)
		if err != nil {
			return err
		}
	}
	report, err := os.ReadFile(dir + "/review.json")
	if err != nil {
		return err
	}
	approval, err := os.ReadFile(dir + "/approval.json")
	if err != nil {
		return err
	}
	fence, err := os.ReadFile(dir + "/writer-fence.json")
	if err != nil {
		return err
	}
	rule := recovery.Startup{Fence: fence, Reviewer: c.RecoveryReviewer, Report: c.RecoveryDigest, Trust: c.Trust, KeyID: c.KeyID}
	if mode == "gateway" {
		rule.Site = c.Audience
	}
	if err := rule.Verify(report, approval, reviewer, issuer); err != nil {
		return errors.New("recovery startup review rejected")
	}
	return nil
}
