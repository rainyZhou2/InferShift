package model

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"strconv"
	"unicode/utf8"
)

const MaxInt = 1<<53 - 1

var (
	ID      = regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,62}$")
	Digest  = regexp.MustCompile("^sha256:[0-9a-f]{64}$")
	ErrJSON = errors.New("invalid-json")
)

func NewID() string {
	var id [16]byte
	rand.Read(id[:])
	return hex.EncodeToString(id[:])
}

// Signed wire objects use only ASCII keys, identifiers and safe integers.
func Canonical(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	var tree any
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	if err = d.Decode(&tree); err != nil {
		panic(err)
	}
	return encode(tree)
}

func encode(v any) []byte {
	var b bytes.Buffer
	e := json.NewEncoder(&b)
	e.SetEscapeHTML(false)
	if err := e.Encode(v); err != nil {
		panic(err)
	}
	return bytes.TrimSpace(b.Bytes())
}

func Hash(v any) string {
	sum := sha256.Sum256(Canonical(v))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func Decode(b []byte, dst any) error {
	if !utf8.Valid(b) {
		return ErrJSON
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	tree, err := read(d, 0)
	if err != nil {
		return ErrJSON
	}
	if _, err = d.Token(); err != io.EOF {
		return ErrJSON
	}
	if err = json.Unmarshal(b, dst); err != nil || !bytes.Equal(encode(tree), Canonical(dst)) {
		return ErrJSON
	}
	return nil
}

func read(d *json.Decoder, depth int) (any, error) {
	if depth > 40 {
		return nil, ErrJSON
	}
	tok, err := d.Token()
	if err != nil {
		return nil, err
	}
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			m := map[string]any{}
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return nil, err
				}
				key, ok := k.(string)
				if !ok {
					return nil, ErrJSON
				}
				if _, exists := m[key]; exists {
					return nil, ErrJSON
				}
				v, err := read(d, depth+1)
				if err != nil {
					return nil, err
				}
				m[key] = v
			}
			_, err := d.Token()
			return m, err
		case '[':
			a := []any{}
			for d.More() {
				v, err := read(d, depth+1)
				if err != nil {
					return nil, err
				}
				a = append(a, v)
			}
			_, err := d.Token()
			return a, err
		}
	case json.Number:
		n, err := strconv.ParseUint(string(t), 10, 53)
		if err == nil {
			return n, nil
		}
	case string, bool:
		return t, nil
	}
	return nil, ErrJSON
}
