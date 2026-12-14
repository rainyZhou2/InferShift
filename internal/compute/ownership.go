package compute

import (
	"fmt"
	"hash/fnv"
	"slices"
	"strings"

	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/store"
)

type devicePosition struct{ Node, Parent string }
type deviceOwner struct {
	devicePosition
	Owner, Contender string
	Epoch, Since     int64
}

func topology(v Inventory) (map[string]devicePosition, map[string]int64, error) {
	ids := map[string]devicePosition{}
	times := map[string]int64{}
	for _, n := range v.Nodes {
		for _, d := range n.Devices {
			id := strings.ToLower(d.UUID)
			if _, found := ids[id]; found {
				return nil, nil, model.Fail(400, "invalid-inventory")
			}
			ids[id] = devicePosition{n.UID, strings.ToLower(d.Parent)}
			times[id] = n.DevicesAt
		}
	}
	return ids, times, nil
}

func releasedDevices(s Snapshot) bool {
	return len(s.Pending) == 0 && !slices.ContainsFunc(s.Releases, func(r Release) bool { return !r.Stopped() })
}

type previousOwner struct {
	snapshot Snapshot
	fleet    fleet.Cluster
}

func (p previousOwner) relinquished(at int64) bool {
	return p.fleet.State == "RETIRED" && p.fleet.Changed < at && releasedDevices(p.snapshot)
}

type knownOwners map[string]*previousOwner

func (owners knownOwners) load(tx *store.Tx, key string) (*previousOwner, error) {
	if p := owners[key]; p != nil {
		return p, nil
	}
	if len(owners) >= 32 {
		return nil, model.Fail(409, "device-conflict")
	}
	p := &previousOwner{}
	if err := tx.Read("compute/cluster/"+key, &p.snapshot); err != nil {
		return nil, err
	}
	if err := tx.Read("fleet/"+key, &p.fleet); err != nil {
		return nil, err
	}
	owners[key] = p
	return p, nil
}

func (s *Snapshot) claim(tx *store.Tx, key string, prior Snapshot, v Inventory) error {
	ids, times, err := topology(v)
	if err != nil {
		return err
	}
	s.DeviceHash = model.Hash(ids)
	s.OwnerEpoch = prior.OwnerEpoch
	if s.DeviceHash == prior.DeviceHash && !prior.DeviceConflict {
		return nil
	}
	byShard := map[uint32][]string{}
	for id := range ids {
		h := fnv.New32a()
		h.Write([]byte(id))
		shard := h.Sum32() % 32
		byShard[shard] = append(byShard[shard], id)
	}
	peers := knownOwners{}
	for shard, devices := range byShard {
		path := fmt.Sprintf("compute/devices/%02d", shard)
		owners := map[string]deviceOwner{}
		if err := optional(tx, path, &owners); err != nil {
			return err
		}
		changed := false
		for _, id := range devices {
			old := owners[id]
			pos := ids[id]
			if old.Owner == key && old.devicePosition == pos {
				s.OwnerEpoch = max(s.OwnerEpoch, old.Epoch)
				if old.Contender != "" {
					rival, err := peers.load(tx, old.Contender)
					if err != nil {
						return err
					}
					if rival.relinquished(times[id]) {
						old.Contender = ""
						owners[id] = old
						changed = true
					} else {
						s.DeviceConflict = true
					}
				}
				continue
			}
			allowed := old.Owner == ""
			if old.Owner == key {
				allowed = old.Contender == "" && releasedDevices(prior) && times[id] > max(old.Since, prior.At)
			} else if old.Owner != "" {
				p, err := peers.load(tx, old.Owner)
				if err != nil {
					return err
				}
				allowed = p.relinquished(times[id]) && (old.Contender == "" || old.Contender == key)
				if !allowed && old.Contender == "" {
					old.Contender = key
					owners[id] = old
					changed = true
					p.snapshot.DeviceConflict = true
					tx.Put("compute/cluster/"+old.Owner, p.snapshot)
				}
			}
			if !allowed {
				s.DeviceConflict = true
				continue
			}
			owners[id] = deviceOwner{devicePosition: pos, Owner: key, Epoch: old.Epoch + 1, Since: times[id]}
			s.OwnerEpoch = max(s.OwnerEpoch, old.Epoch+1)
			changed = true
		}
		if changed {
			tx.Put(path, owners)
		}
	}
	return nil
}
