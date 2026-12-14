package simulation

import (
	"maps"
	"slices"

	"infershift/internal/model"
	"infershift/internal/planner"
)

type Measurement struct {
	Key, Incident                                                                 string
	At, PredictedMS, ActualMS, PredictedTPOT, ActualTPOT, PredictedRPS, ActualRPS int64
	Holdout                                                                       bool
}

type Fit struct {
	Key                                                    string
	Source, Status, DataHash, HardwareHash, DeploymentHash string
	TrainingFrom, TrainingTo, HoldoutFrom, HoldoutTo       int64
	ValidUntil, SafeRPS, MaxInput, MaxOutput               int64
	Training, Holdout                                      int64
	TTFTMS, TPOTMS, MaxRPS                                 int64
	TTFTErrorMS, TPOTErrorMS, RPSError                     int64
}

func (x Experiment) provenance(b planner.Bundle, key string, rows []Measurement) (Fit, error) {
	p := b.Calibration.Profiles[key]
	f := Fit{Key: key, Source: x.MeasurementSource, DataHash: model.Hash(rows), Status: "UNVERIFIED", ValidUntil: b.Calibration.Until, MaxInput: p.MaxInput, MaxOutput: p.MaxOutput, TrainingFrom: model.MaxInt, HoldoutFrom: model.MaxInt}
	type deployment struct {
		Pool, Model, Adapter, Config string
		Source                       planner.Origin
	}
	var deployments []deployment
	hardware := map[string]Hardware{}
	for _, h := range x.Hardware {
		hardware[h.Pool] = h
	}
	var reference string
	complete := true
	for _, pool := range b.Snapshot.Pools {
		if pool.Key != key {
			continue
		}
		deployments = append(deployments, deployment{pool.ID, pool.Model, pool.Adapter, pool.Config, b.Snapshot.Sources[pool.ID]})
		if h, ok := hardware[pool.ID]; ok {
			h.Pool = ""
			digest := model.Hash(h)
			if reference != "" && reference != digest {
				return Fit{}, model.Fail(422, "mixed-calibration-hardware")
			}
			reference = digest
		} else {
			complete = false
		}
	}
	if len(deployments) == 0 {
		return Fit{}, model.Fail(422, "unused-calibration-key")
	}
	f.DeploymentHash = model.Hash([]any{b.Tenant, b.Scope, key, deployments})
	if complete && reference != "" && f.Source != "" {
		f.Status = "VALIDATED"
	}
	f.HardwareHash = reference
	return f, nil
}

type ratio struct{ observed, predicted int64 }

func (r ratio) scale(x int64) int64 { return max(1, (x*r.observed+r.predicted/2)/r.predicted) }
func (r ratio) residual(actual, predicted int64) int64 {
	diff := actual - r.scale(predicted)
	return max(diff, -diff)
}

func (x Experiment) fit(b planner.Bundle) ([]Fit, error) {
	grouped := map[string][]Measurement{}
	seen := map[string]bool{}
	invalid := model.Fail(422, "invalid-calibration-series")
	if x.MeasurementSource != "" && (!model.ID.MatchString(x.MeasurementSource) || len(x.Measurements) == 0) {
		return nil, invalid
	}
	for _, m := range x.Measurements {
		if _, ok := b.Calibration.Profiles[m.Key]; !ok || !model.ID.MatchString(m.Incident) || seen[m.Incident] || m.At <= 0 || m.At > b.Snapshot.AsOf ||
			min(m.PredictedMS, m.ActualMS, m.PredictedTPOT, m.ActualTPOT, m.ActualRPS, m.PredictedRPS) <= 0 ||
			max(m.PredictedMS, m.ActualMS, m.PredictedTPOT, m.ActualTPOT) > 60000 || max(m.ActualRPS, m.PredictedRPS) > 1e7 {
			return nil, invalid
		}
		seen[m.Incident] = true
		grouped[m.Key] = append(grouped[m.Key], m)
	}
	fits := []Fit{}
	for _, key := range slices.Sorted(maps.Keys(grouped)) {
		rows := grouped[key]
		p := b.Calibration.Profiles[key]
		var ttft, tpot, rate ratio
		f, err := x.provenance(b, key, rows)
		if err != nil {
			return nil, err
		}
		for _, m := range rows {
			if m.Holdout {
				continue
			}
			f.TrainingFrom = min(f.TrainingFrom, m.At)
			f.TrainingTo = max(f.TrainingTo, m.At)
			f.Training++
			ttft.observed += m.ActualMS
			ttft.predicted += m.PredictedMS
			tpot.observed += m.ActualTPOT
			tpot.predicted += m.PredictedTPOT
			rate.observed += m.ActualRPS
			rate.predicted += m.PredictedRPS
		}
		f.Holdout = int64(len(rows)) - f.Training
		if f.Training < 3 || f.Holdout < 1 {
			return nil, invalid
		}
		f.TTFTMS = ttft.scale(p.TTFTms)
		f.TPOTMS = tpot.scale(p.TPOTms)
		f.MaxRPS = rate.scale(p.MaxRPS)
		if max(f.TTFTMS, f.TPOTMS) > 60000 || f.MaxRPS > 1e7 || f.MaxRPS <= p.ErrorRPS {
			return nil, invalid
		}
		for _, m := range rows {
			if !m.Holdout {
				continue
			}
			if m.At <= f.TrainingTo {
				return nil, invalid
			}
			f.HoldoutFrom = min(f.HoldoutFrom, m.At)
			f.HoldoutTo = max(f.HoldoutTo, m.At)
			f.TTFTErrorMS = max(f.TTFTErrorMS, ttft.residual(m.ActualMS, m.PredictedMS))
			f.TPOTErrorMS = max(f.TPOTErrorMS, tpot.residual(m.ActualTPOT, m.PredictedTPOT))
			f.RPSError = max(f.RPSError, rate.residual(m.ActualRPS, m.PredictedRPS))
		}
		if f.RPSError > p.ErrorRPS || f.TTFTMS+f.TTFTErrorMS > b.Policy.TTFTms || f.TPOTMS+f.TPOTErrorMS > b.Policy.TPOTms {
			f.Status = "DRIFT"
		}
		if f.Status == "VALIDATED" {
			f.SafeRPS = max(0, min(p.MaxRPS, f.MaxRPS)-p.ErrorRPS)
		}
		fits = append(fits, f)
	}
	return fits, nil
}

func AdjustedCalibration(base planner.Calibration, fits []Fit) planner.Calibration {
	base.Profiles = maps.Clone(base.Profiles)
	for _, f := range fits {
		if f.Status == "DRIFT" {
			continue
		}
		p := base.Profiles[f.Key]
		p.TTFTms = max(p.TTFTms, f.TTFTMS+f.TTFTErrorMS)
		p.TPOTms = max(p.TPOTms, f.TPOTMS+f.TPOTErrorMS)
		p.MaxRPS = min(p.MaxRPS, f.MaxRPS)
		p.ErrorRPS = max(p.ErrorRPS, f.RPSError)
		base.Profiles[f.Key] = p
	}
	return base
}
