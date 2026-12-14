package routing

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"infershift/internal/model"
	"slices"
)

func (c Client) validVersions() bool {
	if len(c.Versions) == 0 {
		return c.Cohort == ""
	}
	if len(c.Versions) > 15 || !model.ID.MatchString(c.Cohort) {
		return false
	}
	seen := map[string]bool{c.Version: true}
	for _, v := range c.Versions {
		if !validVersion(v) || seen[v] {
			return false
		}
		seen[v] = true
	}
	return true
}

func cohort(nodes []Node, c Client, q Query) []Node {
	sum := sha256.Sum256([]byte(c.Cohort + "/" + c.Class + "/" + q.RequestID))
	return distribution(nodes, c).at(int64(binary.BigEndian.Uint64(sum[:8]) % 100))
}

type buckets struct {
	groups     [][]Node
	boundaries [100]bool
}

func distribution(nodes []Node, c Client) buckets {
	groups := map[string][]Node{}
	for _, n := range nodes {
		if n.Model == c.Model && (n.Version == c.Version || slices.Contains(c.Versions, n.Version)) {
			key := n.Cluster + "/" + n.Pool + "/" + n.Stage
			groups[key] = append(groups[key], n)
		}
	}
	var table buckets
	table.boundaries[0] = true
	for _, rows := range groups {
		slices.SortFunc(rows, func(a, b Node) int { return cmp.Or(cmp.Compare(a.Version, b.Version), cmp.Compare(a.ID, b.ID)) })
		var total int64

		for _, n := range rows {
			if n.Weight < 1 || n.Weight > 100 {
				total = -1
				break
			}
			total += n.Weight
			if total < 100 {
				table.boundaries[total] = true
			}
		}
		if total == 100 {
			table.groups = append(table.groups, rows)
		}
	}
	return table
}
func (b buckets) at(bucket int64) []Node {
	result := make([]Node, 0, len(b.groups))
	for _, rows := range b.groups {
		pos := bucket
		for _, n := range rows {
			if pos < n.Weight {
				result = append(result, n)
				break
			}
			pos -= n.Weight
		}
	}
	return result
}
