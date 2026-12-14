package engine

import (
	"strings"
	"testing"
)

func TestExplicitRuntimeContracts(t *testing.T) {
	image := "repo/model@sha256:" + strings.Repeat("a", 64)
	for _, p := range Profiles() {
		runtime := Runtime{Engine: p.Name, Version: "1.2.3", Image: image, Stages: []string{"unified", "prefill"}, Handoff: true}
		site := Site{Schema: 1, Apply: true, Runtimes: []Runtime{runtime}}
		if !site.Valid() || !site.Supports(p.Name, image, "prefill") || site.Supports(p.Name, image, "decode") || site.Supports(p.Name, image+"x", "unified") {
			t.Fatal(p.Name)
		}
		site.Runtimes[0].Handoff = false
		if site.Valid() {
			t.Fatal("split inference enabled without handoff")
		}
		site.Runtimes = nil
		if site.Supports(p.Name, image, "prefill") || site.Supports(p.Name, image, "unified") != (p.Entrypoint != "") {
			t.Fatal(p.Name)
		}
		site.Apply = false
		if site.Supports(p.Name, image, "unified") {
			t.Fatal("read-only site admitted deployment")
		}
	}
}
