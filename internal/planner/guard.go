package planner

import "infershift/internal/model"

func (p Policy) Reachable(limits []model.Limit) bool {
	if p.Observer != "" {
		for _, l := range limits {
			if l.RPS < (p.MinSamples+WindowSec-1)/WindowSec {
				return false
			}
		}
	}
	return true
}

const (
	WindowSec       int64 = 30
	RequiredWindows int64 = 3
	MaxTargets            = 38
)

func (p Policy) VerificationSec() int64 {
	windows := max(RequiredWindows, (p.HoldSec+WindowSec-1)/WindowSec)
	return windows*WindowSec + WindowSec + (p.MaxSkewMS+999)/1000 + 1
}

func FitsCell(targets, charges int) bool {
	return targets > 0 && targets <= MaxTargets && charges > 0 && 2*targets+charges <= 110
}
