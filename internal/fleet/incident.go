package fleet

import (
	"errors"

	"infershift/internal/store"
)

type Peak struct{ Util, KV, TTFT, TPOT, Active int64 }

type Incident struct {
	Trigger                                   *Sample `json:",omitempty"`
	Alarm                                     Alarm
	Pool, Snapshot                            string
	Revision, Samples, LastAt, ClusterVersion int64
	Peak                                      Peak
	Timeline                                  []Change
	Legacy                                    bool
}

func (v *Incident) observe(c *Cluster, a Alarm) {
	v.Alarm = a
	v.Pool = c.Pool
	start := a.Opened
	if a.SampleAt > 0 && a.SampleAt <= a.Opened {
		start = a.SampleAt
	}
	for _, m := range c.History {
		if m.At <= v.LastAt || m.At < start || a.Resolved != 0 && m.At > a.Resolved {
			continue
		}
		if m.At == a.SampleAt {
			v.Trigger = &m
		}
		v.LastAt = m.At
		v.Samples++
		v.Peak.Util = max(v.Peak.Util, m.Util)
		v.Peak.KV = max(v.Peak.KV, m.KV)
		v.Peak.TTFT = max(v.Peak.TTFT, m.TTFT)
		v.Peak.TPOT = max(v.Peak.TPOT, m.TPOT)
		v.Peak.Active = max(v.Peak.Active, m.Active)
	}
	for i, m := range c.Events {
		if c.Version-int64(len(c.Events)-1-i) <= v.ClusterVersion || m.At < a.Opened-300 || a.Resolved != 0 && m.At > a.Resolved || m.Action == "ACK" {
			continue
		}
		v.Timeline = tail(append(v.Timeline, m), 30)
	}
	v.ClusterVersion = c.Version
}

func LegacyIncident(c *Cluster, a Alarm) Incident {
	v := Incident{Legacy: true}
	v.observe(c, a)
	return v
}

func retainIncident(tx *store.Tx, domain string, c *Cluster, a Alarm, opened bool) error {
	key := "incident/" + domain + c.ID + "/" + a.ID
	var v Incident
	if opened {
		var ref struct {
			Snapshot string
			Revision int64
		}
		if err := tx.Read("current/"+domain, &ref); err != nil && !errors.Is(err, store.Missing) {
			return err
		}
		v.Snapshot, v.Revision = ref.Snapshot, ref.Revision
	} else if err := tx.Read(key, &v); errors.Is(err, store.Missing) {
		v.Legacy = true
	} else if err != nil {
		return err
	}
	if v.Alarm.Resolved != 0 {
		return nil
	}
	v.observe(c, a)
	tx.Put(key, v)
	return nil
}
