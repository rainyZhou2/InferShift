package workload

import (
	"errors"

	"infershift/internal/model"
	"infershift/internal/store"
)

// Read the existing deployment record under the fleet CAS, including records written before retirement checks existed.
func CheckRetirement(tx *store.Tx, key, cluster, source string, generation, now int64) error {
	var snap struct {
		Cluster, Source string
		Generation, At  int64
		Hardware        []struct{ Reserved int64 }
		Releases        []Release
	}
	err := tx.Read("compute/cluster/"+key, &snap)
	if errors.Is(err, store.Missing) {
		return nil
	}
	if err != nil {
		return err
	}
	held := model.Fail(409, "deployment-active")
	if snap.Cluster != cluster || snap.Releases == nil {
		return held
	}
	for _, h := range snap.Hardware {
		if h.Reserved != 0 {
			return held
		}
	}
	if len(snap.Releases) > 0 && (snap.Generation != generation || snap.Source != source || snap.At <= 0 || snap.At > now || now-snap.At >= Freshness) {
		return held
	}
	for _, r := range snap.Releases {
		if r.Spec.Cluster != cluster || !r.Stopped() {
			return held
		}
	}
	return nil
}

func PendingWrites(tx *store.Tx, key string) (bool, error) {
	var snap struct{ Pending map[string]struct{} }
	err := tx.Read("compute/cluster/"+key, &snap)
	if errors.Is(err, store.Missing) {
		return false, nil
	}
	return len(snap.Pending) > 0, err
}
