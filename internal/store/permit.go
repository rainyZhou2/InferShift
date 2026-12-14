package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	client "go.etcd.io/etcd/client/v3"
)

var PermitExpired = errors.New("transaction permit expired")

type permitIssuer interface {
	issuePermit(context.Context, time.Time, func() time.Time) (string, int64, error)
}

type permitKey struct{}
type permit struct {
	key   string
	rev   int64
	until time.Time
	now   func() time.Time
}

func WithPermit(parent context.Context, db Backend, until time.Time, now func() time.Time) (context.Context, context.CancelFunc, error) {
	ctx, cancel := context.WithTimeout(parent, until.Sub(now()))
	p := permit{until: until, now: now}
	if issuer, ok := db.(permitIssuer); ok {
		var err error
		p.key, p.rev, err = issuer.issuePermit(ctx, until, now)
		if err != nil {
			cancel()
			return nil, nil, err
		}
	}
	return context.WithValue(ctx, permitKey{}, p), cancel, nil
}

func (e Etcd) issuePermit(ctx context.Context, until time.Time, now func() time.Time) (string, int64, error) {
	// A lease is a second fence. etcd can raise its TTL, so refuse
	// grants which could outlive the remaining approval interval.
	if until.Sub(now()) < 6*time.Second {
		return "", 0, PermitExpired
	}
	lease, err := e.Client.Grant(ctx, 5)
	if err != nil {
		return "", 0, err
	}
	if time.Duration(lease.TTL+1)*time.Second > until.Sub(now()) {
		return "", 0, PermitExpired
	}
	key := fmt.Sprintf("approval-permit/%x", lease.ID)
	r, err := e.Client.Put(ctx, e.Prefix+key, "true", client.WithLease(lease.ID))
	if err != nil {
		return "", 0, err
	}
	return key, r.Header.Revision, nil
}

func (t *Tx) BeforeCommit(check func(*Tx) error) { t.before = append(t.before, check) }

func (t *Tx) checkCommit() error {
	if err := t.ctx.Err(); err != nil {
		return err
	}
	for _, check := range t.before {
		if err := check(t); err != nil {
			return err
		}
	}
	if p, ok := t.ctx.Value(permitKey{}).(permit); ok {
		if !p.now().Before(p.until) {
			return PermitExpired
		}
		if p.key != "" {
			t.read[p.key] = Entry{Revision: p.rev}
			t.Delete(p.key)
		}
	}
	return t.ctx.Err()
}
