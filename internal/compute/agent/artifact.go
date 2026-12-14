package agent

import (
	"slices"
	"strings"

	"infershift/internal/compute"
)

type verifier struct {
	Name, Image   string
	Command, Args []string
}

func verifyArgs(a compute.Artifact) []string {
	return []string{"verify-artifact", a.WeightsDigest, a.TokenizerDigest}
}

func verifierManifest(a compute.Artifact) object {
	return object{"name": "verify-artifact", "image": a.Image, "command": []string{"/agent"}, "args": verifyArgs(a), "securityContext": object{"allowPrivilegeEscalation": false, "readOnlyRootFilesystem": true, "capabilities": object{"drop": []string{"ALL"}}}}
}

func validVerifier(init []verifier, a compute.Artifact) bool {
	if a.RuntimeVersion == "" {
		return len(init) == 0
	}
	return len(init) == 1 && init[0].Name == "verify-artifact" && init[0].Image == a.Image && slices.Equal(init[0].Command, []string{"/agent"}) && slices.Equal(init[0].Args, verifyArgs(a))
}

type verification struct {
	Name, Image, ImageID string
	State                struct{ Terminated *struct{ ExitCode *int } }
}

// A CRI may report a local tag in status.image even for a digest-pinned
// Pod. Always verify the requested spec and immutable imageID separately.
func verified(p pod, a compute.Artifact) bool {
	if len(p.Spec.Containers) != 1 || p.Spec.Containers[0].Image != a.Image || !validVerifier(p.Spec.InitContainers, a) || len(p.Status.ContainerStatuses) != 1 {
		return false
	}
	repo, digest, ok := strings.Cut(a.Image, "@")
	match := func(image, id string) bool {
		return (image == a.Image || (strings.HasPrefix(image, repo+":") && !strings.Contains(image, "@"))) && (id == digest || id == a.Image)
	}
	status := p.Status.ContainerStatuses[0]
	if !ok || digest == "" || !match(status.Image, status.ImageID) {
		return false
	}
	init := p.Status.InitContainerStatuses
	if a.RuntimeVersion == "" {
		return len(init) == 0
	}
	if len(init) != 1 || init[0].Name != "verify-artifact" || !match(init[0].Image, init[0].ImageID) {
		return false
	}
	t := init[0].State.Terminated
	return t != nil && t.ExitCode != nil && *t.ExitCode == 0
}
