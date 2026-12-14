package transport

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"

	"infershift/internal/model"
)

// ProviderObject reads a single bounded external JSON object. Reject ambiguous
// top-level keys before a second status or claim can replace the first one.
func ProviderObject(r io.Reader, maxBytes int64) (map[string]json.RawMessage, error) {
	raw, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBytes || !utf8.Valid(raw) || !json.Valid(raw) {
		return nil, model.ErrJSON
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return nil, model.ErrJSON
	}
	fields := map[string]json.RawMessage{}
	seen := map[string]bool{}
	for decoder.More() {
		key, err := decoder.Token()
		name, ok := key.(string)
		normalized := strings.ToLower(name)
		var value json.RawMessage
		if err != nil || !ok || seen[normalized] || decoder.Decode(&value) != nil {
			return nil, model.ErrJSON
		}
		seen[normalized] = true
		fields[name] = value
	}
	return fields, nil
}
