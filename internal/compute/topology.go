package compute

import (
	"cmp"
	"regexp"
	"slices"

	"infershift/internal/model"
)

var migProfile = regexp.MustCompile(`^[1-9][0-9]*g\.[1-9][0-9]*gb$`)

func validProfile(p string) bool { return len(p) <= 59 && migProfile.MatchString(p) }

func (h Hardware) key() string { return (Spec{SKU: h.SKU, MIG: h.MIG}).Key() }

func (s *Snapshot) addHardware(n Node, physical, children map[string]bool) error {
	invalid := model.Fail(400, "invalid-inventory")
	for profile, units := range n.MIGAllocatable {
		if !validProfile(profile) || units < 0 || units > 256 {
			return invalid
		}
	}
	parents := map[string]Device{}
	slicesByProfile := map[string]int64{}
	sliceMemory := map[string]int64{}
	for _, d := range n.Devices {
		if d.Parent == "" {
			parents[d.UUID] = d
		} else {
			slicesByProfile[d.MIG]++
			sliceMemory[d.Parent] += d.MemoryMiB
		}
	}
	units := map[string][]Device{}
	for _, d := range n.Devices {
		seen := map[string]bool{}
		for _, peer := range d.NVLink {
			if !physical[peer] || peer == d.UUID || seen[peer] {
				return invalid
			}
			seen[peer] = true
		}
		if d.Parent != "" {
			parent := parents[d.Parent]
			if parent.SKU != d.SKU || sliceMemory[d.Parent] > parent.MemoryMiB {
				return invalid
			}
			if !parent.Healthy || !validProfile(d.MIG) || n.MIGAllocatable[d.MIG] != slicesByProfile[d.MIG] {
				continue
			}
		} else if children[d.UUID] || d.MIG != "" {
			continue
		}
		if !n.Ready || !d.Healthy || int64(len(physical)) != n.GPUs || n.Product != "" && n.Product != d.SKU {
			continue
		}
		if d.MIG == "" {
			s.Healthy++
		}
		key := (Spec{SKU: d.SKU, MIG: d.MIG}).Key()
		units[key] = append(units[key], d)
	}
	for key, devices := range units {
		first := devices[0]
		// A resource request cannot distinguish two instances of one profile.
		if first.MIG != "" && int64(len(devices)) != n.MIGAllocatable[first.MIG] {
			continue
		}
		h := s.hardware(key)
		if h == nil {
			if len(s.Hardware) >= 64 {
				return invalid
			}
			s.Hardware = append(s.Hardware, Hardware{SKU: first.SKU, MIG: first.MIG, MemoryMiB: first.MemoryMiB})
			h = &s.Hardware[len(s.Hardware)-1]
		}
		// Kubernetes allocates any device of a requested resource type. Prove the
		// local topology for every possible selection before pinning a host.
		host := Host{Name: n.Name, Zone: n.Zone, Units: int64(len(devices)), MemoryMiB: first.MemoryMiB, NUMA: first.NUMA != "", NVLink: len(devices) > 1 && len(devices) <= 65}
		for _, d := range devices {
			host.MemoryMiB = min(host.MemoryMiB, d.MemoryMiB)
			host.NUMA = host.NUMA && d.NUMA == first.NUMA
			if host.NVLink {
				for _, peer := range devices {
					if peer.UUID != d.UUID && !slices.Contains(d.NVLink, peer.UUID) {
						host.NVLink = false
						break
					}
				}
			}
		}
		h.Hosts = append(h.Hosts, host)
		h.MemoryMiB = min(h.MemoryMiB, host.MemoryMiB)
		h.GPUs += host.Units
		h.Bins = append(h.Bins, host.Units)
	}
	return nil
}

func (h Host) matches(spec Spec) bool {
	return (spec.Zone == "" || h.Zone == spec.Zone) && h.MemoryMiB >= spec.MinMemoryMiB &&
		(spec.Topology != "NUMA" && spec.Topology != "NUMA_NVLINK" || h.NUMA) &&
		(spec.Topology != "NVLINK" && spec.Topology != "NUMA_NVLINK" || h.NVLink)
}

func located(i Intent, placement map[string]int64) (int64, bool) {
	if len(placement) == 0 {
		return 0, true
	}
	if len(placement) > MaxReplicas {
		return 0, false
	}
	var members int64
	var allowed map[string]bool
	if i.Spec.Constrained() {
		allowed = make(map[string]bool, len(i.Hosts))
		for _, name := range i.Hosts {
			allowed[name] = true
		}
	}
	for host, n := range placement {
		if n <= 0 || n > MaxReplicas || !deviceID.MatchString(host) || allowed != nil && !allowed[host] || i.Spec.Nodes() > 1 && n != 1 {
			return 0, false
		}
		members += n
	}
	return members / i.Spec.Nodes(), members%i.Spec.Nodes() == 0 && members/i.Spec.Nodes() <= MaxReplicas
}

// Bound workloads share one immutable Kubernetes pod template. Growth may
// only consume capacity within the original required node affinity.
func assignedHosts(h *Hardware, releases []Release) (map[string]Host, bool) {
	free := make(map[string]Host, len(h.Hosts))
	for _, host := range h.Hosts {
		free[host.Name] = host
	}
	// Charge each observed Pod at its real location before placing pending ranks.
	for _, r := range releases {
		if r.Spec.Key() != h.key() || len(r.Observed.PodHosts) == 0 {
			continue
		}
		actual, ok := located(r.Intent, r.Observed.PodHosts)
		if !ok || r.Spec.Parallel < 1 || actual*r.Spec.Parallel > r.Reserved {
			return nil, false
		}
		rank := r.Spec.Parallel / r.Spec.Nodes()
		for name, n := range r.Observed.PodHosts {
			host, ok := free[name]
			if !ok || host.Units < n*rank {
				return nil, false
			}
			host.Units -= n * rank
			free[name] = host
		}
	}
	for _, r := range releases {
		if r.Spec.Key() != h.key() || r.Reserved == 0 || !r.Spec.Constrained() {
			continue
		}
		if len(r.Hosts) == 0 || r.Spec.Parallel < 1 || r.Reserved%r.Spec.Parallel != 0 {
			return nil, false
		}
		rank := r.Spec.Parallel / r.Spec.Nodes()
		if rank == 0 {
			return nil, false
		}
		actual, _ := located(r.Intent, r.Observed.PodHosts)
		left := r.Reserved - actual*r.Spec.Parallel
		for _, name := range r.Hosts {
			host, ok := free[name]
			if !ok || !host.matches(r.Spec) {
				return nil, false
			}
			take := min(left, host.Units/rank*rank)
			if r.Spec.Nodes() > 1 {
				take = min(take, rank)
			}
			host.Units -= take
			free[name] = host
			left -= take
		}
		if left != 0 {
			return nil, false
		}
	}
	return free, true
}

func (s Snapshot) bindHosts(i *Intent) bool {
	return s.bindHostsExcept(i, nil)
}

func (s Snapshot) bindHostsExcept(i *Intent, excluded map[string]int64) bool {
	spec := i.Spec
	if !spec.Constrained() {
		return true
	}
	h := s.hardware(spec.Key())
	if h == nil {
		return false
	}
	free, ok := assignedHosts(h, s.Releases)
	if !ok {
		return false
	}
	rank := spec.Parallel / spec.Nodes()
	candidates := []Host{}
	for _, host := range free {
		if excluded[host.Name] == 0 && host.matches(spec) && host.Units >= rank {
			candidates = append(candidates, host)
		}
	}
	slices.SortFunc(candidates, func(a, b Host) int {
		return cmp.Or(cmp.Compare(a.Units, b.Units), cmp.Compare(a.Name, b.Name))
	})
	left := max(spec.Replicas, spec.Auto.Max) * spec.Nodes()
	for _, host := range candidates {
		i.Hosts = append(i.Hosts, host.Name)
		if spec.Nodes() > 1 {
			left--
		} else {
			left -= host.Units / rank
		}
		if left <= 0 || len(i.Hosts) == 256 {
			break
		}
	}
	return len(i.Hosts) > 0
}

func (s Snapshot) holdsAll() bool {
	for _, r := range s.Releases {
		if r.Reserved > 0 && s.hardware(r.Spec.Key()) == nil {
			return false
		}
	}
	for _, h := range s.Hardware {
		if h.Reserved > 0 && !s.fits(h.key()) {
			return false
		}
	}
	return true
}
