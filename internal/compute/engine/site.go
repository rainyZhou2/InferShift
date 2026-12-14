package engine

import (
	"infershift/internal/model"
	"regexp"
	"slices"
)

type Site struct {
	Schema   int64
	Apply    bool
	Runtimes []Runtime `json:",omitempty"`
	Images   []string  `json:",omitempty"`
}
type Runtime struct {
	WeightsDigest, TokenizerDigest string `json:",omitempty"`
	MaxNodes                       int64  `json:",omitempty"`
	Engine, Version, Image         string
	Stages                         []string
	Handoff                        bool
}
type RuntimeReport struct {
	WeightsDigest, TokenizerDigest                     string `json:",omitempty"`
	Nodes, Rank                                        int64  `json:",omitempty"`
	Engine, Version, Image, Model, ModelVersion, Stage string
	Handoff                                            bool
}

var releaseVersion = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.+-]{0,63}$`)
var image = regexp.MustCompile(`^[a-z0-9]+([.-][a-z0-9]+)*(:[0-9]{1,5})?(/[a-z0-9]+([._-][a-z0-9]+)*)+@sha256:[0-9a-f]{64}$`)

func ValidVersion(value string) bool { return releaseVersion.MatchString(value) }

func ValidImage(value string) bool { return len(value) <= 512 && image.MatchString(value) }

func (s Site) Valid() bool {
	if s.Schema != 1 || len(s.Runtimes) > 128 || len(s.Images) > 128 {
		return false
	}
	for i, img := range s.Images {
		if !ValidImage(img) || slices.Contains(s.Images[:i], img) {
			return false
		}
	}
	seen := map[string]bool{}
	for _, r := range s.Runtimes {
		if _, ok := Lookup(r.Engine); !ok || !ValidImage(r.Image) || len(s.Images) > 0 && !slices.Contains(s.Images, r.Image) || !releaseVersion.MatchString(r.Version) || len(r.Stages) == 0 || len(r.Stages) > 3 || seen[r.Image] {
			return false
		}
		if r.MaxNodes < 0 || r.MaxNodes == 1 || r.MaxNodes > 8 {
			return false
		}
		if r.MaxNodes > 0 || r.WeightsDigest != "" || r.TokenizerDigest != "" {
			if !model.Digest.MatchString(r.WeightsDigest) || !model.Digest.MatchString(r.TokenizerDigest) {
				return false
			}
		}
		seen[r.Image] = true
		for i, stage := range r.Stages {
			if slices.Contains(r.Stages[:i], stage) || stage != "unified" && (!r.Handoff || stage != "prefill" && stage != "decode") {
				return false
			}
		}
	}
	return true
}

func (s Site) Lookup(engine, image, stage string) (Runtime, bool) {
	if s.Schema != 1 || !s.Apply || len(s.Images) > 0 && !slices.Contains(s.Images, image) {
		return Runtime{}, false
	}
	if len(s.Runtimes) == 0 {
		p, ok := Lookup(engine)
		return Runtime{}, ok && p.Entrypoint != "" && stage == "unified"
	}
	for _, r := range s.Runtimes {
		if r.Engine == engine && r.Image == image && slices.Contains(r.Stages, stage) {
			return r, true
		}
	}
	return Runtime{}, false
}

func (s Site) Supports(engine, image, stage string) bool {
	_, ok := s.Lookup(engine, image, stage)
	return ok
}
