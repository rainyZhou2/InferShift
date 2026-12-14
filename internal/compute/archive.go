package compute

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
)

type ModelArchive struct {
	Header
	Model, ArtifactVersion string
}

type ArchiveRecord struct {
	Kind, RequestID, Actor, Digest string
	At                             int64
	Artifact                       Artifact
	Deployment                     *Release                   `json:",omitempty"`
	Window                         *platform.DeploymentWindow `json:",omitempty"`
}

func (r ArchiveRecord) digest() string { r.Digest = ""; return model.Hash(r) }

func (r ArchiveRecord) key() string { return fmt.Sprintf("%016d/%s", model.MaxInt-r.At, r.RequestID) }

func (r ArchiveRecord) save(tx *store.Tx, domain string) {
	r.Digest = r.digest()
	tx.Put("compute/history/"+domain+r.key(), r)
}

type HistoryPage struct {
	Items []ArchiveRecord
	Next  string
}

var historyCursor = regexp.MustCompile(`^[0-9]{16}/[a-z0-9][a-z0-9-]{0,62}$`)

func History(ctx context.Context, s *control.Service, d, after string) (HistoryPage, error) {
	const limit = 32
	var page HistoryPage
	prefix := "compute/history/" + d
	if after != "" {
		if !historyCursor.MatchString(after) {
			return page, model.Fail(400, "invalid-cursor")
		}
		after = prefix + after
	}
	keys, err := s.DB.Scan(ctx, prefix, after, limit+1)
	if err != nil {
		return page, err
	}
	if len(keys) > limit {
		keys = keys[:limit]
		page.Next = strings.TrimPrefix(keys[limit-1], prefix)
	}
	rows, err := store.Many[ArchiveRecord](ctx, s.DB, "", keys)
	if err != nil {
		return page, err
	}
	page.Items = make([]ArchiveRecord, 0, len(keys))
	for _, key := range keys {
		item, ok := rows[key]
		if !ok || prefix+item.key() != key || item.digest() != item.Digest {
			return HistoryPage{}, model.Fail(409, "archive-corrupt")
		}
		page.Items = append(page.Items, item)
	}
	return page, nil
}

type references struct {
	Indexed  bool
	Revision string
	Count    int64
}

func trackReference(tx *store.Tx, domain string, a Artifact, request string, delta int64) error {
	key := "compute/ref/" + domain + a.Model + "/" + a.Version
	var ref references
	if err := optional(tx, key, &ref); err != nil {
		return err
	}
	if ref.Indexed {
		ref.Count += delta
		if ref.Count < 0 {
			return model.Fail(409, "reference-conflict")
		}
	}
	ref.Revision = request
	tx.Put(key, ref)
	return nil
}

func (s *Snapshot) archive(tx *store.Tx, d string, r *Release, c fleet.Cluster, record ArchiveRecord) (Result, error) {
	if !r.Stopped() || c.State != "RETIRED" && !s.canShrink(c, record.At) {
		return Result{}, model.Fail(409, "deployment-active")
	}
	if err := unallocated(tx, r.Pool); err != nil {
		return Result{}, err
	}
	id := r.Spec.ID
	for _, peer := range s.Releases {
		if peer.Prior == id {
			return Result{}, model.Fail(409, "model-referenced")
		}
	}
	delta := int64(-1)
	key := group(r.Spec)
	if principal := s.Principals[key]; principal.ID == id && c.State != "RETIRED" {
		delta = 0
		if principal.State == "FROZEN" {
			principal.State = "DRAINED"
			principal.Changed = record.At
			s.Principals[key] = principal
		}
	}
	if err := trackReference(tx, d, r.Artifact, record.RequestID, delta); err != nil {
		return Result{}, err
	}
	record.Kind = "DEPLOYMENT"
	record.Artifact = r.Artifact
	record.Deployment = r
	if w, ok := s.Windows[id]; ok {
		record.Window = &w
		delete(s.Windows, id)
	}
	record.save(tx, d)
	result := Result{id, "ARCHIVED", r.Version + 1}
	s.Releases = slices.DeleteFunc(s.Releases, func(v Release) bool { return v.Spec.ID == id })
	if !slices.ContainsFunc(s.Releases, func(v Release) bool { return v.Spec.Auto.Max > 0 }) {
		tx.Delete("compute/auto/" + d + s.Cluster)
	}
	tx.Put("compute/cluster/"+d+s.Cluster, s)
	return result, nil
}

// Pre-index releases have no trustworthy count. Every concurrent reference change advances Revision.
func legacyReferences(ctx context.Context, s *control.Service, d string, q ModelArchive) (references, error) {
	ref, err := store.Get[references](ctx, s.DB, "compute/ref/"+d+q.Model+"/"+q.ArtifactVersion)
	if err != nil && !errors.Is(err, store.Missing) {
		return ref, err
	}
	if ref.Indexed {
		return ref, nil
	}
	err = visitClusters(ctx, s, d, func(group []Snapshot) error {
		for _, snap := range group {
			for k, p := range snap.Principals {
				if strings.HasPrefix(k, q.Model+"/") && p.Version == q.ArtifactVersion {
					return model.Fail(409, "model-referenced")
				}
			}
			for _, r := range snap.Releases {
				if r.Spec.Model == q.Model && r.Spec.Version == q.ArtifactVersion {
					return model.Fail(409, "model-referenced")
				}
			}
		}
		return nil
	})
	return ref, err
}

func ArchiveModel(ctx context.Context, s *control.Service, a control.Identity, q ModelArchive) (Result, error) {
	if a.Role != "operator" {
		return Result{}, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(q.Model) || !label.MatchString(q.ArtifactVersion) || q.Version != 1 || !model.ID.MatchString(q.RequestID) {
		return Result{}, model.Fail(400, "invalid-artifact")
	}
	before, err := legacyReferences(ctx, s, platform.Domain(a), q)
	if err != nil {
		return Result{}, err
	}
	return write(ctx, s, a, q.Header, "ARCHIVE_MODEL", q, func(tx *store.Tx, d string, now int64) (Result, error) {
		path := d + q.Model + "/" + q.ArtifactVersion
		var artifact Artifact
		if err := tx.Read("compute/model/"+path, &artifact); err != nil {
			return Result{}, err
		}
		var ref references
		if err := optional(tx, "compute/ref/"+path, &ref); err != nil {
			return Result{}, err
		}
		if ref.Count != 0 || !ref.Indexed && ref != before {
			return Result{}, model.Fail(409, "model-referenced")
		}
		var count int
		if err := tx.Read("compute/models/"+d, &count); err != nil {
			return Result{}, err
		}
		if count < 1 {
			return Result{}, model.Fail(409, "reference-conflict")
		}
		record := ArchiveRecord{Kind: "MODEL", Actor: a.Subject, RequestID: q.RequestID, At: now, Artifact: artifact}
		record.save(tx, d)
		tx.Put("compute/model-history/"+path, record.key())
		tx.Delete("compute/model/" + path)
		tx.Put("compute/models/"+d, count-1)
		return Result{q.Model, "ARCHIVED", 2}, nil
	})
}
