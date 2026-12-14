package routing

import (
	"bytes"
	"encoding/json"
	"infershift/internal/model"
	"slices"
	"strings"
)

func (b Backend) validAliases() bool {
	if len(b.Aliases) > 16 {
		return false
	}
	seen := map[string]bool{b.Model: true}
	for _, alias := range b.Aliases {
		if !model.ID.MatchString(alias) || seen[alias] {
			return false
		}
		seen[alias] = true
	}
	return true
}

func (b Backend) matchesResponse(raw []byte) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return false
	}
	seen := map[string]bool{}
	for d.More() {
		token, err := d.Token()
		key, ok := token.(string)
		if err != nil || !ok {
			return false
		}
		key = strings.ToLower(key)
		switch key {
		case "model", "model_version", "version":
			var value string
			if seen[key] || d.Decode(&value) != nil || value == "" {
				return false
			}
			seen[key] = true
			if key == "model" {
				if value != b.Model && !slices.Contains(b.Aliases, value) {
					return false
				}
			} else if value != b.Version {
				return false
			}
		default:
			var skip json.RawMessage
			if d.Decode(&skip) != nil {
				return false
			}
		}
	}
	return true
}

func (p *Plane) bindTrace(t *Trace, s *Snapshot, path Path) {
	t.Target, t.Decode, t.Pool = path.Target, path.Decode, path.Pool
	t.Revision, t.DecodeRevision = 0, 0
	for _, n := range s.Nodes {
		if n.ID == path.Target {
			t.TokenizerDigest = n.TokenizerDigest
			t.Model, t.ModelVersion, t.Revision = n.Model, n.Version, n.Revision
		}
		if n.ID == path.Decode {
			t.DecodeRevision = n.Revision
		}
	}
}
