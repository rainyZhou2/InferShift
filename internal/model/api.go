package model

import "slices"

type Evaluation struct {
	AtomicShards bool     `json:"atomicShards,omitempty"`
	Replaces     string   `json:"replaces,omitempty"`
	ShadowSource string   `json:"shadowSource,omitempty"`
	RequestID    string   `json:"requestId"`
	Scope        string   `json:"scope"`
	Snapshot     string   `json:"snapshot"`
	Policy       string   `json:"policy"`
	Calibration  string   `json:"calibration"`
	Failed       []string `json:"failedDomains"`
	Demand       int64    `json:"demandRps"`
	Horizon      int64    `json:"horizonSec"`
	Mode         string   `json:"mode"`
	Seed         int64    `json:"seed"`
}

func (e Evaluation) Valid() bool {
	if e.AtomicShards && (e.Mode != "Guarded" || e.Replaces != "") || !ID.MatchString(e.RequestID) ||
		!ID.MatchString(e.Scope) ||
		!Digest.MatchString(e.Snapshot) ||
		!Digest.MatchString(e.Policy) ||
		!Digest.MatchString(e.Calibration) {
		return false
	}
	seen := map[string]bool{}
	for _, id := range e.Failed {
		if !ID.MatchString(id) || seen[id] {
			return false
		}
		seen[id] = true
	}
	return (e.Replaces == "" || e.Mode == "Guarded" && ID.MatchString(e.Replaces)) && (e.ShadowSource == "" || e.Mode == "Shadow" && ID.MatchString(e.ShadowSource)) && len(seen) > 0 &&
		len(seen) <= 64 &&
		e.Demand > 0 &&
		e.Demand <= MaxInt &&
		e.Horizon >= 1 &&
		e.Horizon <= 3600 &&
		e.Seed >= 0 &&
		e.Seed < 1<<31 &&
		slices.Contains([]string{"Replay", "Shadow", "Advisory", "Guarded"}, e.Mode)
}

type Transition struct {
	RequestID string `json:"requestId"`
	Digest    string `json:"planDigest"`
	Action    string `json:"action"`
	Step      int    `json:"step"`
	Evidence  string `json:"evidence"`
}

func (t Transition) Valid() bool {
	return ID.MatchString(t.RequestID) &&
		Digest.MatchString(t.Digest) &&
		Digest.MatchString(t.Evidence) &&
		t.Step >= 0 &&
		t.Step < 32 &&
		slices.Contains([]string{"APPROVE", "RESERVE", "APPLY", "HOLD", "COMPENSATE", "REVOKE"}, t.Action)
}

type Operation struct {
	ID       string `json:"operationId"`
	Version  int64  `json:"resourceVersion"`
	State    string `json:"state"`
	Evidence string `json:"evidence"`
}

type Decision struct {
	AtomicDigest string   `json:"atomicDigest,omitempty"`
	PlanID       string   `json:"planId"`
	RequestID    string   `json:"requestId"`
	Scope        string   `json:"scope"`
	Mode         string   `json:"mode"`
	Verdict      string   `json:"verdict"`
	Snapshot     string   `json:"snapshot"`
	Policy       string   `json:"policy"`
	Calibration  string   `json:"calibration"`
	Proof        string   `json:"proof"`
	Until        string   `json:"validUntil"`
	Reasons      []string `json:"reasons"`
	Steps        []Step   `json:"steps"`
}

type Step struct {
	Offset     int64   `json:"offsetSec"`
	Hold       int64   `json:"holdSec"`
	Limits     []Limit `json:"limits"`
	Unassigned int64   `json:"unassignedRps"`
	Advance    string  `json:"advanceWhen"`
	Stop       string  `json:"stopWhen"`
}

type Limit struct {
	Pool       string `json:"pool"`
	Class      string `json:"trafficClass"`
	Ingress    string `json:"ingress"`
	RPS        int64  `json:"incrementRps"`
	Burst      int64  `json:"burstRequests"`
	InFlight   int64  `json:"maxInFlight"`
	Retry      int64  `json:"retryRps"`
	Bottleneck string `json:"bottleneck"`
}

func (l Limit) Route() string { return l.Ingress + "/" + l.Pool + "/" + l.Class }

type Fault struct {
	Status    int    `json:"-"`
	Code      string `json:"code"`
	RequestID string `json:"requestId"`
	Retryable bool   `json:"retryable"`
}

func (f *Fault) Error() string { return f.Code }
func Fail(status int, code string) error {
	return &Fault{Status: status, Code: code, Retryable: status == 503 || status == 429}
}
