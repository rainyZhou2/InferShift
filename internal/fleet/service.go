package fleet

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"infershift/internal/compute/workload"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/store"
)

type receipt struct {
	Hash   string
	Result Result
}

func (s Service) Command(ctx context.Context, a Actor, cmd Command) (Result, error) {
	if !model.ID.MatchString(cmd.RequestID) || !model.ID.MatchString(cmd.Config.ID) {
		return Result{}, model.Fail(400, "invalid-cluster")
	}
	if a.Role != "operator" && a.Role != "sre" {
		return Result{}, model.Fail(403, "forbidden")
	}
	if a.Role == "sre" && !slices.Contains([]string{"DRAIN", "ACK"}, cmd.Action) {
		return Result{}, model.Fail(403, "forbidden")
	}
	var result Result
	var drainPending bool
	key := a.Domain + cmd.Config.ID
	hash := model.Hash([]any{a.Subject, cmd})
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		drainPending = false
		rk := "fleet-receipts/" + a.Domain + cmd.RequestID
		var prior receipt
		if err := tx.Read(rk, &prior); err == nil {
			if prior.Hash != hash {
				return model.Fail(409, "idempotency-conflict")
			}
			result = prior.Result
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		now := s.Now().Unix()
		var c Cluster
		err := tx.Read("fleet/"+key, &c)
		if err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if c.Version != cmd.Version {
			return model.Fail(412, "stale-version")
		}
		if cmd.Action == "DRAIN" && c.State == "ACTIVE" {
			pending, err := workload.PendingWrites(tx, key)
			if err != nil {
				return err
			}
			if pending {
				drainPending = true
				if !c.DrainPending {
					c.DrainPending = true
					c.save(tx, a.Domain, now)
					tx.Put("fleet-drain/"+key+"/"+cmd.RequestID, Change{now, a.Subject, "DRAIN_PENDING", c.State})
				}
				return nil
			}
			c.DrainPending = false
		}
		if cmd.Action == "REGISTER" {
			if err == nil {
				return model.Fail(409, "cluster-exists")
			}
			if !ValidRegistration(cmd.Config, cmd.Rules) {
				return model.Fail(400, "invalid-config")
			}
			var count int
			ck := "fleet-count/" + a.Domain
			if err := tx.Read(ck, &count); err != nil && !errors.Is(err, store.Missing) {
				return err
			}
			if count >= 8192 {
				return model.Fail(429, "fleet-full")
			}
			tx.Put(ck, count+1)
			var binding Binding
			if err := tx.Read(bindingKey(a.Domain, cmd.Config.Pool), &binding); err == nil {
				return model.Fail(409, "pool-bound")
			} else if !errors.Is(err, store.Missing) {
				return err
			}
			c = Cluster{Config: cmd.Config, Rules: cmd.Rules, State: "REGISTERED", History: []Sample{}, Alarms: []Alarm{}, Events: []Change{}}
		} else {
			if err != nil {
				return err
			}
			if err := c.change(tx, cmd, a.Subject, now); err != nil {
				return err
			}
		}
		if c.Generation == 0 {
			c.Generation = c.Version
		}
		if cmd.Action == "RETIRE" {
			if err := workload.CheckRetirement(tx, key, c.ID, c.Source, c.Generation, now); err != nil {
				return err
			}
		}
		if cmd.Action == "EDIT" {
			var permit struct{ Config Config }
			if err := tx.Read("compute/permit/"+key, &permit); err == nil {
				if permit.Config.Source != c.Source {
					return model.Fail(409, "cluster-bound")
				}
			} else if !errors.Is(err, store.Missing) {
				return err
			}
			tx.Delete("report-keys/" + key)
		}
		c.Version++
		switch cmd.Action {
		case "ACK":
			c.AlarmVersion++
		case "RULES":
			c.RuleVersion++
		default:
			c.Generation = c.Version
			c.Changed = now
		}
		change := Change{now, a.Subject, cmd.Action, c.State}
		c.Events = tail(append(c.Events, change), 30)
		tx.Put(fmt.Sprintf("fleet-audit/%s/%020d", key, c.Version), change)
		if err := s.assess(tx, a.Domain, &c, now); err != nil {
			return err
		}
		c.save(tx, a.Domain, now)
		result = Result{c.ID, c.State, c.Version}
		tx.Put(rk, receipt{hash, result})
		return nil
	})
	if err == nil && drainPending {
		return Result{}, model.Fail(409, "deployment-write-pending")
	}
	return result, err
}

func tail[T any](items []T, n int) []T {
	if len(items) > n {
		return items[len(items)-n:]
	}
	return items
}

func PoolAllocated(tx *store.Tx, pool string) (bool, error) {
	var budget planner.Budget
	if err := tx.Read("ledger/pool-rate/"+pool, &budget); err != nil && !errors.Is(err, store.Missing) {
		return false, err
	}
	return budget.Used != 0, nil
}
func (c *Cluster) change(tx *store.Tx, cmd Command, actor string, now int64) error {
	if c.State == "RETIRED" {
		return model.Fail(409, "retired")
	}
	switch cmd.Action {
	case "EDIT":
		if c.State != "REGISTERED" && c.State != "MAINTENANCE" {
			return model.Fail(409, "invalid-state")
		}
		if !cmd.Config.valid() || cmd.Config.Pool != c.Pool {
			return model.Fail(400, "invalid-config")
		}
		if len(c.History) > 0 && c.Fresh(now) && c.Latest().Active > 0 {
			return model.Fail(409, "drain-unconfirmed")
		}
		c.Config = cmd.Config
		c.History = []Sample{}
	case "ACTIVATE":
		if c.State != "REGISTERED" && c.State != "MAINTENANCE" {
			return model.Fail(409, "invalid-state")
		}
		if !c.CanActivate(now) {
			return model.Fail(409, "heartbeat-required")
		}
		c.State = "ACTIVE"
	case "DRAIN":
		if c.State != "ACTIVE" {
			return model.Fail(409, "invalid-state")
		}
		c.State = "DRAINING"
	case "MAINTAIN", "RETIRE":
		if cmd.Action == "RETIRE" && c.State == "REGISTERED" && (len(c.History) == 0 || c.DrainConfirmed(now)) {
			c.State = "RETIRED"
		} else {
			if cmd.Action == "MAINTAIN" && c.State != "DRAINING" || cmd.Action == "RETIRE" && c.State != "MAINTENANCE" {
				return model.Fail(409, "invalid-state")
			}
			if !c.DrainConfirmed(now) {
				return model.Fail(409, "drain-unconfirmed")
			}
			if cmd.Action == "MAINTAIN" {
				c.State = "MAINTENANCE"
			} else {
				c.State = "RETIRED"
			}
		}
		allocated, err := PoolAllocated(tx, c.Pool)
		if err != nil {
			return err
		}
		if allocated {
			return model.Fail(409, "budget-active")
		}
	case "ACK":
		for i := range c.Alarms {
			alarm := &c.Alarms[i]
			if alarm.ID == cmd.AlarmID && alarm.Resolved == 0 && alarm.AckAt == 0 {
				alarm.AckAt = now
				alarm.AckBy = actor
				return nil
			}
		}
		return model.Fail(409, "alarm-changed")
	case "RULES":
		if !cmd.Rules.valid() {
			return model.Fail(400, "invalid-rules")
		}
		c.Rules = cmd.Rules
	default:
		return model.Fail(400, "invalid-action")
	}
	return nil
}

func (c *Cluster) save(tx *store.Tx, domain string, now int64) {
	tx.Put("signal/"+domain+"cluster/"+c.ID, true)
	tx.Put("fleet/"+domain+c.ID, c)
	tx.Put("deadline/fleet/"+domain+c.ID, c.deadline())
	tx.Put(bindingKey(domain, c.Pool), Binding{c.ID, c.State == "ACTIVE" && c.Ready(now), c.Latest().At})
}

func (s Service) Report(ctx context.Context, a Actor, r Report) (Result, error) {
	if a.Role != "observer" {
		return Result{}, model.Fail(403, "forbidden")
	}
	if !model.ID.MatchString(r.ID) || !model.ID.MatchString(r.RequestID) {
		return Result{}, model.Fail(400, "invalid-report")
	}
	clusterKey := "fleet/" + a.Domain + r.ID
	rk := "report-receipts/" + a.Domain + r.ID + "/" + r.RequestID
	key := "report-keys/" + a.Domain + r.ID
	var result Result
	err := store.Update(ctx, s.DB, func(tx *store.Tx) error {
		// Fetch the independent rows together. Their exact revisions are still
		// compared at commit, including the absence of a prior receipt.
		if err := tx.Prefetch([]string{clusterKey, rk, key}); err != nil {
			return err
		}
		var c Cluster
		if err := tx.Read(clusterKey, &c); err != nil {
			return err
		}
		if c.Source != a.Subject {
			return model.Fail(403, "wrong-observer")
		}
		hash := model.Hash([]any{a.Subject, r})
		var prior receipt
		if err := tx.Read(rk, &prior); err == nil {
			if prior.Hash != hash {
				return model.Fail(409, "idempotency-conflict")
			}
			result = prior.Result
			return nil
		} else if !errors.Is(err, store.Missing) {
			return err
		}
		if c.Generation == 0 {
			c.Generation = c.Version
		}
		if c.State == "RETIRED" || r.Version < c.Generation || r.Version > c.Version {
			return model.Fail(412, "stale-version")
		}
		result = Result{c.ID, c.State, r.Version}
		tx.Put(rk, receipt{hash, result})
		now := s.Now().Unix()
		if !r.Sample.valid(now) || slices.Contains(r.Sample.Peers, c.ID) || r.Sample.At < c.Changed {
			return model.Fail(400, "invalid-sample")
		}
		var keys []string
		if err := tx.Read(key, &keys); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		if i := slices.Index(keys, r.RequestID); i >= 0 {
			if i < len(c.History) && model.Hash(c.History[i]) == model.Hash(r.Sample) {
				return nil
			}
			return model.Fail(409, "idempotency-conflict")
		}
		if r.Sample.At <= c.Latest().At {
			if r.Sample.At == c.Latest().At && model.Hash(c.Latest()) == model.Hash(r.Sample) {
				return nil
			}
			return model.Fail(409, "stale-sample")
		}
		wasReady := c.State == "ACTIVE" && c.Ready(now) && c.Latest().GPUs == r.Sample.GPUs
		var oldBinding Binding
		keyBinding := bindingKey(a.Domain, c.Pool)
		if wasReady {
			if err := tx.Read(keyBinding, &oldBinding); err != nil && !errors.Is(err, store.Missing) {
				return err
			}
		}
		tx.Put(key, tail(append(keys, r.RequestID), 60))
		c.History = tail(append(c.History, r.Sample), 60)
		if s.Archive != nil {
			if err := s.Archive(tx, a.Domain, c); err != nil {
				return err
			}
		}
		if err := s.assess(tx, a.Domain, &c, now); err != nil {
			return err
		}
		c.save(tx, a.Domain, now)
		if wasReady && c.State == "ACTIVE" && c.Ready(now) {
			tx.KeepEligibility(clusterKey)
			if oldBinding.ID == c.ID && oldBinding.Allowed(now) && oldBinding.Seen <= r.Sample.At {
				tx.KeepEligibility(keyBinding)
			}
		}
		return nil
	})
	return result, err
}
