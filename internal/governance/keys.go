package governance

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"slices"
	"strings"
)

type KeyChange struct {
	RequestID, Action, ID              string
	Subject, Role, Certificate, Digest string `json:",omitempty"`
	Expires                            int64  `json:",omitempty"`
}
type Credential struct {
	ID, Subject, Role, Certificate string
	Expires, Revoked               int64
}
type secret struct {
	Credential
	Digest string
}

func Fingerprint(raw []byte) string {
	h := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(h[:])
}
func ChangeKey(ctx context.Context, s *control.Service, a control.Identity, k KeyChange) error {
	if a.Role != "operator" {
		return model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(k.RequestID) || !model.ID.MatchString(k.ID) {
		return model.Fail(400, "invalid-key")
	}
	d := platform.Domain(a)
	hash := model.Hash([]any{a.Subject, k})
	return store.Update(ctx, s.DB, func(tx *store.Tx) error {
		if err := Check(tx, a); err != nil {
			return err
		}
		key := "key/" + d + k.ID
		rid := "credential-receipts/" + d + k.RequestID
		var previous string
		if err := tx.Read(rid, &previous); err == nil {
			if previous != hash {
				return model.Fail(409, "idempotency-conflict")
			}
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		var row secret
		now := s.Now().Unix()
		err := tx.Read(key, &row)
		if err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		switch k.Action {
		case "ISSUE":
			if err == nil {
				return model.Fail(409, "key-exists")
			}
			if !model.ID.MatchString(k.Subject) || !slices.Contains([]string{"observer", "automation", "auditor"}, k.Role) || !model.Digest.MatchString(k.Certificate) || !model.Digest.MatchString(k.Digest) || k.Expires <= now || k.Expires > now+86400*30 {
				return model.Fail(400, "invalid-credential")
			}
			identity := a
			identity.Subject = k.Subject
			identity.Role = k.Role
			if err := Check(tx, identity); err != nil {
				return err
			}
			row = secret{Credential{k.ID, k.Subject, k.Role, k.Certificate, k.Expires, 0}, k.Digest}
		case "REVOKE":
			if err != nil {
				return err
			}
			if row.Revoked == 0 {
				row.Revoked = now
				row.Digest = ""
			}
		default:
			return model.Fail(400, "invalid-action")
		}
		tx.Put(key, row)
		tx.Put(rid, hash)
		return nil
	})
}

func verifiedKey(v secret, token, cert string, now int64) bool {
	return v.Revoked == 0 && v.Expires > now && v.Certificate == cert && subtle.ConstantTimeCompare([]byte(v.Digest), []byte(Fingerprint([]byte(token)))) == 1
}
func ResolveKey(ctx context.Context, s *control.Service, token, cert string) (control.Identity, error) {
	denied := model.Fail(401, "unauthorized")
	parts := strings.Split(token, ".")
	if len(parts) != 5 || parts[0] != "isk" || len(parts[4]) != 64 || !model.ID.MatchString(parts[1]) || !model.ID.MatchString(parts[2]) || !model.ID.MatchString(parts[3]) {
		return control.Identity{}, denied
	}
	a := control.Identity{Tenant: parts[1], Scope: parts[2]}
	key := "key/" + platform.Domain(a) + parts[3]
	v, err := store.Get[secret](ctx, s.DB, key)
	if err != nil || !verifiedKey(v, parts[4], cert, s.Now().Unix()) {
		return control.Identity{}, denied
	}
	a.Subject = v.Subject
	a.Role = v.Role
	return a, nil
}
func RecheckKey(tx *store.Tx, token, cert string, a control.Identity, now int64) error {
	parts := strings.Split(token, ".")
	var v secret
	if len(parts) != 5 || tx.Read("key/"+platform.Domain(a)+parts[3], &v) != nil || !verifiedKey(v, parts[4], cert, now) {
		return model.Fail(401, "unauthorized")
	}
	return nil
}
