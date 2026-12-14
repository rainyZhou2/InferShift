package control

import (
	"errors"
	"infershift/internal/model"
	"infershift/internal/store"
)

type StreamRange struct {
	Source string `json:"source"`
	Boot   string `json:"boot"`
	First  int64  `json:"first"`
	Last   int64  `json:"last"`
}

type streamProgress struct {
	Ends   map[string]int64
	Digest string
}

func AdvanceStreams(tx *store.Tx, key string, streams []StreamRange, digest string) error {
	if len(streams) == 0 || len(streams) > 16384 || !model.Digest.MatchString(digest) {
		return model.Fail(409, "missing-stream")
	}
	var prior streamProgress
	err := tx.Read(key, &prior)
	if err != nil && !errors.Is(err, store.Missing) {
		return err
	}
	if err == nil && (len(prior.Ends) != len(streams) || prior.Digest == digest) {
		return model.Fail(409, "stream-conflict")
	}
	marker := key + "/consumed/" + digest
	var done bool
	if err = tx.Read(marker, &done); err == nil {
		return model.Fail(409, "reused-digest")
	} else if !errors.Is(err, store.Missing) {
		return err
	}
	next := streamProgress{Ends: map[string]int64{}, Digest: digest}
	for _, v := range streams {
		k := v.Source + "/" + v.Boot
		end, seen := prior.Ends[k]
		_, duplicate := next.Ends[k]
		if !model.ID.MatchString(v.Source) || !model.ID.MatchString(v.Boot) || v.First < 1 || v.Last < v.First || v.Last > model.MaxInt || duplicate || (prior.Ends != nil && (!seen || end+1 != v.First)) {
			return model.Fail(409, "stream-discontinuity")
		}
		next.Ends[k] = v.Last
	}
	tx.Put(key, next)
	tx.Put(marker, true)
	return nil
}
