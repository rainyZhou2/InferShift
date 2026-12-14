package routing

import (
	"crypto/sha256"
	"net/http"
	"regexp"
	"slices"

	"infershift/internal/model"
)

const (
	planHeader    = "X-InferShift-Plan"
	sessionHeader = "X-InferShift-Session"
)

var validSession = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,128}$`).MatchString

func validateIntent(r *http.Request, c Client) error {
	if len(r.Header.Values("X-InferShift-Permit")) != 0 {
		return model.Fail(400, "invalid-permit")
	}
	if plans := r.Header.Values(planHeader); len(plans) > 1 || len(plans) == 1 && !model.Digest.MatchString(plans[0]) {
		return model.Fail(400, "invalid-plan")
	}
	if keys := r.Header.Values(sessionHeader); len(keys) > 1 || len(keys) == 1 && (!c.Affinity || !validSession(keys[0])) {
		return model.Fail(400, "invalid-session")
	}
	return nil
}

func checkPlan(r *http.Request, active string) error {
	if plan := r.Header.Get(planHeader); plan != "" && plan != active {
		return model.Fail(412, "plan-mismatch")
	}
	return nil
}

func requestHash(r *http.Request, fields ...any) string {
	if key := r.Header.Get(sessionHeader); key != "" {
		fields = append(fields, key)
	}
	return model.Hash(fields)
}

func (p *Plane) session(r *http.Request, subject string) string {
	if key := r.Header.Get(sessionHeader); key != "" {
		return model.Hash([]string{p.cfg.Domain, subject, key})
	}
	return ""
}

func (p *Plane) selectPaths(policy Policy, q Query, nodes []Node, c Client, now int64, session string) []Path {
	bucket := q
	if session != "" {
		bucket.RequestID = session
	}
	paths := p.scheduler.schedule(policy, q, cohort(nodes, c, bucket), now, c.Versions).Paths
	if session == "" || len(paths) < 2 {
		return paths
	}
	// Rendezvous hashing only ranks paths that have passed every hard constraint.
	rank := func(path Path) [32]byte {
		return sha256.Sum256([]byte(session + "/" + path.Target + "/" + path.Decode))
	}
	winner, score := 0, rank(paths[0])
	for i, path := range paths[1:] {
		if v := rank(path); slices.Compare(v[:], score[:]) > 0 {
			winner, score = i+1, v
		}
	}
	first := paths[winner]
	copy(paths[1:winner+1], paths[:winner])
	paths[0] = first
	return paths
}
