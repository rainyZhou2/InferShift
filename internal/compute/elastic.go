package compute

import (
	"cmp"
	"slices"
)

type ScaleAdvice struct {
	ID, Reason       string
	Current, Desired int64
}

func scaleAdvice(r Release, at int64) ScaleAdvice {
	a := r.Spec.Auto
	count := r.Spec.Replicas
	out := ScaleAdvice{r.Spec.ID, "STABLE", count, count}
	switch {
	case r.Frozen || !r.Healthy():
		out.Reason = "WAIT_READY"
	case at-r.ScaledAt < a.CooldownSec:
		out.Reason = "COOLDOWN"
	default:
		need := (r.Observed.Queue + a.TargetQueue - 1) / a.TargetQueue
		out.Reason = "QUEUE"
		if a.TargetActive > 0 {
			n := (r.Observed.Active + a.TargetActive - 1) / a.TargetActive
			if n > need {
				out.Reason = "ACTIVE"
				need = n
			}
		}
		floor := a.Min
		if at >= a.PrewarmAt && at < a.PrewarmUntil {
			floor = a.PrewarmReplicas
			if floor > need {
				need = floor
				out.Reason = "PREWARM"
			}
		}
		if need > count && count < a.Max {
			out.Desired = min(need, a.Max, count+max(1, a.MaxStep))
		} else if r.IdleWindows >= 3 && count > floor && drained(&r, at) {
			out.Reason = "IDLE"
			out.Desired = count - 1
		} else {
			out.Reason = "STABLE"
		}
	}
	return out
}

func (s Snapshot) scalePlans(now int64) []ScaleAdvice {
	var plans []ScaleAdvice
	priorities := map[string]int64{}
	for _, r := range s.Releases {
		if r.Spec.Auto.Max == 0 || r.Spec.Auto.TargetQueue <= 0 {
			continue
		}
		priorities[r.Spec.ID] = r.Spec.Auto.Priority
		plan := scaleAdvice(r, s.At)
		if s.Pending[r.Spec.ID].RequestID != "" || s.DeviceConflict || now >= min(s.DeviceUntil, s.At+Freshness) {
			plan.Reason = "HOLD"
			plan.Desired = plan.Current
		}
		plans = append(plans, plan)
	}
	slices.SortFunc(plans, func(a, b ScaleAdvice) int {
		return cmp.Or(cmp.Compare(priorities[b.ID], priorities[a.ID]), cmp.Compare(a.ID, b.ID))
	})
	return plans
}
