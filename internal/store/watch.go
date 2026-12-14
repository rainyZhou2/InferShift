package store

import (
	"context"
	"errors"
	client "go.etcd.io/etcd/client/v3"
	"strings"
)

var Reset = errors.New("stream revision no longer available")

type Change struct {
	Revision int64
	Keys     []string
}
type Feed interface {
	Head(context.Context, string) (int64, error)
	Follow(context.Context, string, int64, func(Change) error) error
}

func (e Etcd) Head(ctx context.Context, prefix string) (int64, error) {
	r, err := e.Client.Get(ctx, e.Prefix+prefix, client.WithPrefix(), client.WithLimit(1), client.WithKeysOnly())
	if err != nil {
		return 0, err
	}
	return r.Header.Revision, nil
}
func (e Etcd) Follow(ctx context.Context, prefix string, after int64, emit func(Change) error) error {
	path := e.Prefix + prefix
	watch := e.Client.Watch(client.WithRequireLeader(ctx), path, client.WithPrefix(), client.WithRev(after+1))
	for r := range watch {
		if r.CompactRevision > 0 {
			return Reset
		}
		if err := r.Err(); err != nil {
			return err
		}
		change := Change{}
		for _, event := range r.Events {
			change.Revision = max(change.Revision, event.Kv.ModRevision)
			change.Keys = append(change.Keys, strings.TrimPrefix(string(event.Kv.Key), path))
		}
		if len(change.Keys) > 0 {
			if err := emit(change); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}
