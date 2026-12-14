package fleet

import (
	"context"
	"errors"
	"infershift/internal/model"
	"infershift/internal/store"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

type ArchiveSample func(*store.Tx, string, Cluster) error

type PublishAlert func(*store.Tx, string, string, Alarm) error

type Service struct {
	Notify  PublishAlert
	Archive ArchiveSample
	DB      store.Backend
	Now     func() time.Time
}
type Actor struct{ Domain, Subject, Role string }

type Config struct {
	ID, Name, Region, Pool, Engine, Source string
	LatE3, LonE3                           int64
}

func (c Config) valid() bool {
	return model.ID.MatchString(c.ID) && model.ID.MatchString(c.Region) && model.ID.MatchString(c.Pool) && model.ID.MatchString(c.Engine) && model.ID.MatchString(c.Source) &&
		strings.TrimSpace(c.Name) != "" && utf8.RuneCountInString(c.Name) <= 48 && strings.IndexFunc(c.Name, unicode.IsControl) == -1 && c.LatE3 >= 0 && c.LatE3 <= 180000 && c.LonE3 >= 0 && c.LonE3 <= 360000
}

type Sample struct {
	At, GPUs, Util, KV, RPS, TTFT, TPOT, Active int64
	Healthy, Drained                            bool
	Peers                                       []string
	Latency                                     string `json:",omitempty"`
}

func (m Sample) LatencyValid() bool {
	switch m.Latency {
	case "", "MEASURED":
		return m.TTFT > 0 && m.TPOT > 0
	case "SINGLE_TOKEN":
		return m.TTFT > 0 && m.TPOT == 0
	default:
		return false
	}
}

func (m Sample) valid(now int64) bool {
	if m.Latency != "" && !m.LatencyValid() && !(m.Latency == "MISSING" && m.TTFT == 0 && m.TPOT == 0) {
		return false
	}
	if m.Util < 0 || m.KV < 0 || m.RPS < 0 || m.TTFT < 0 || m.TPOT < 0 || m.Active < 0 || m.At > now || m.At <= now-Freshness || m.GPUs < 1 || m.GPUs > 1000000 || m.Util > 100 || m.KV > 100 || m.RPS > 1e8 || m.TTFT > 3600000 || m.TPOT > 3600000 || m.Active > 1e9 || len(m.Peers) > 64 || m.Drained && (m.Active != 0 || m.RPS != 0) {
		return false
	}
	seen := map[string]bool{}
	for _, id := range m.Peers {
		if seen[id] || !model.ID.MatchString(id) {
			return false
		}
		seen[id] = true
	}
	return true
}

type Thresholds struct{ Util, KV, TTFT, TPOT int64 }

func (r Thresholds) valid() bool {
	return r.Util > 0 && r.Util <= 100 && r.KV > 0 && r.KV <= 100 && r.TTFT > 0 && r.TTFT <= 60000 && r.TPOT > 0 && r.TPOT <= 60000
}

func ValidRegistration(c Config, r Thresholds) bool { return c.valid() && r.valid() }

type Alarm struct {
	SampleAt                              int64 `json:",omitempty"`
	ID, Kind, Level, AckBy                string
	Opened, AckAt, Resolved, Value, Limit int64
}
type Change struct {
	At                   int64
	Actor, Action, State string
}
type Cluster struct {
	DrainPending bool `json:",omitempty"`
	Config
	State                                                   string
	Version, Generation, RuleVersion, AlarmVersion, Changed int64
	Rules                                                   Thresholds
	History                                                 []Sample
	Alarms                                                  []Alarm
	Events                                                  []Change
}
type Command struct {
	RequestID, Action, AlarmID string
	Version                    int64
	Config                     Config
	Rules                      Thresholds
}
type Report struct {
	RequestID, ID string
	Version       int64
	Sample        Sample
}
type Result struct {
	ID, State string
	Version   int64
}

const Freshness int64 = 75

func (c Cluster) Latest() Sample {
	if len(c.History) == 0 {
		return Sample{}
	}
	return c.History[len(c.History)-1]
}
func (c Cluster) Fresh(now int64) bool {
	m := c.Latest()
	return m.At > 0 && m.At <= now && now-m.At < Freshness
}
func (c Cluster) Ready(now int64) bool {
	return !c.DrainPending && c.Fresh(now) && c.Latest().Healthy
}

func (c Cluster) CanActivate(now int64) bool {
	return (c.State == "REGISTERED" || c.State == "MAINTENANCE") && c.Ready(now) && (c.Latest().At > c.Changed || c.State == "REGISTERED" && c.Latest().At == c.Changed)
}

func (c Cluster) DrainConfirmed(now int64) bool {
	m := c.Latest()
	if !c.Fresh(now) || !m.Drained || m.Active != 0 || m.RPS != 0 {
		return false
	}
	return c.State == "REGISTERED" || m.At > c.Changed
}

type Binding struct {
	ID      string
	Enabled bool
	Seen    int64
}

func (b Binding) Allowed(now int64) bool    { return b.Enabled && now >= b.Seen && now-b.Seen < Freshness }
func bindingKey(domain, pool string) string { return "binding/" + domain + pool }

func Check(tx *store.Tx, domain string, limits []model.Limit, now int64) error {
	keys := make([]string, 0, len(limits))
	for _, l := range limits {
		keys = append(keys, bindingKey(domain, l.Pool))
	}
	if err := tx.PrefetchEligibility(keys); err != nil {
		return err
	}
	for _, l := range limits {
		var b Binding
		err := tx.Read(bindingKey(domain, l.Pool), &b)
		if errors.Is(err, store.Missing) {
			return model.Fail(409, "pool-unregistered")
		}
		if err != nil {
			return err
		}
		if !b.Allowed(now) {
			return model.Fail(409, "pool-not-active")
		}
	}
	return nil
}

func Excluded(ctx context.Context, db store.Backend, domain string, pools []string, now int64, requireBinding bool) (map[string]bool, error) {
	excluded, _, err := Eligibility(ctx, db, domain, pools, now, requireBinding)
	return excluded, err
}

func Eligibility(ctx context.Context, db store.Backend, domain string, pools []string, now int64, requireBinding bool) (map[string]bool, map[string]string, error) {
	bindings, err := store.Many[Binding](ctx, db, bindingKey(domain, ""), pools)
	if err != nil {
		return nil, nil, err
	}
	excluded := map[string]bool{}
	sources := map[string]string{}
	for _, pool := range pools {
		b, ok := bindings[pool]
		if ok {
			sources[pool] = "REGISTRY"
		} else {
			sources[pool] = "SNAPSHOT"
		}
		if !ok && requireBinding || ok && !b.Allowed(now) {
			excluded[pool] = true
		}
	}
	return excluded, sources, nil
}
