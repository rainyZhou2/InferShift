package incidents

import (
	"cmp"
	"errors"
	"fmt"
	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/planner"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"
)

type Review struct {
	Version, At                       int64
	Author, Assignee, Cause, FollowUp string
}
type Update struct {
	RequestID, Cluster, Alarm string
	Review                    struct {
		Version                   int64
		Assignee, Cause, FollowUp string
	}
}

type Analysis struct {
	Trigger                            *fleet.Sample `json:",omitempty"`
	Cluster                            string
	Alarm                              fleet.Alarm
	DurationSec, Samples               int64
	Peak                               fleet.Peak
	Affected                           []string
	Timeline                           []fleet.Change
	Advice                             string
	Review                             Review
	Snapshot, GraphStatus, NextHistory string
	Revision                           int64
	Legacy                             bool
	History                            []Review
}

func analyze(cluster string, event fleet.Incident, graph map[string][]string, now int64) Analysis {
	a := event.Alarm
	out := Analysis{
		Cluster: cluster, Alarm: a, Trigger: event.Trigger, Legacy: event.Legacy, Snapshot: event.Snapshot, Revision: event.Revision,
		Samples: event.Samples, Peak: event.Peak, GraphStatus: "MISSING", History: []Review{},
		Timeline: append([]fleet.Change{}, event.Timeline...), Affected: []string{},
	}
	if a.Opened == 0 {
		return out
	}
	end := now
	if a.Resolved > 0 {
		end = a.Resolved
	}
	out.DurationSec = max(0, end-a.Opened)
	if graph != nil {
		out.GraphStatus = "CAPTURED"
		for k := range planner.FailureClosure(graph, []string{event.Pool}) {
			out.Affected = append(out.Affected, k)
		}
		slices.Sort(out.Affected)
	}
	add := func(at int64, who, action string) {
		if at > 0 {
			out.Timeline = append(out.Timeline, fleet.Change{At: at, Actor: who, Action: action, State: a.Kind})
		}
	}
	add(a.SampleAt, "observer", "SAMPLE")
	add(a.Opened, "monitor", "OPEN")
	add(a.AckAt, a.AckBy, "ACK")
	add(a.Resolved, "monitor", "RESOLVED")
	slices.SortStableFunc(out.Timeline, func(a, b fleet.Change) int { return cmp.Compare(a.At, b.At) })
	out.Advice = map[string]string{
		"LATENCY_MISSING": "检查客户端首 Token 和逐 Token 延迟采集，补齐有效样本后再评估达标情况。",
		"TTFT":            "核查排队时间、预填充吞吐与冷缓存占比，比较备用池的首 Token 延迟。",
		"TPOT":            "检查解码并发、跨卡通信与长序列占比，先压低在途上限。",
		"GPU":             "核对副本负载与可用显存，检查扩容策略及节点健康度。",
		"KV":              "检查长上下文与前缀复用，评估缓存驱逐对重算和首 Token 延迟的影响。",
		"OFFLINE":         "确认采集凭据、网络与最近心跳，证据恢复前停止向该池增加流量。",
		"UNHEALTHY":       "核对推理引擎与设备状态，检查在途请求，评估冻结授权并排空。",
	}[a.Kind]
	return out
}
func Register(mux *http.ServeMux, s *control.Service) {
	mux.HandleFunc("GET /v1/incidents", func(w http.ResponseWriter, r *http.Request) {
		out, err := list(r.Context(), s.DB, platform.Domain(platform.Identity(r)), r.URL.Query())
		if err != nil {
			transport.Error(w, "", err)
			return
		}
		transport.JSON(w, 200, out)
	})
	mux.HandleFunc("GET /v1/incidents/{cluster}/{alarm}", func(w http.ResponseWriter, r *http.Request) {
		out, err := detail(r.Context(), s, platform.Domain(platform.Identity(r)), r.PathValue("cluster"), r.PathValue("alarm"), r.URL.Query().Get("after"))
		if err != nil {
			transport.Error(w, "", err)
			return
		}
		transport.JSON(w, 200, out)
	})
	mux.HandleFunc("POST /v1/incidents", func(w http.ResponseWriter, r *http.Request) {
		a := platform.Identity(r)
		d := platform.Domain(a)
		id := r.Header.Get("Idempotency-Key")
		var c Update
		if a.Role != "operator" && a.Role != "sre" {
			transport.Error(w, id, model.Fail(403, "forbidden"))
			return
		}
		if err := transport.Body(w, r, &c); err != nil {
			transport.Error(w, id, err)
			return
		}
		v := Review{Version: c.Review.Version, Assignee: c.Review.Assignee, Cause: c.Review.Cause, FollowUp: c.Review.FollowUp}
		if !model.ID.MatchString(id) || id != c.RequestID || !model.ID.MatchString(c.Cluster) || !model.ID.MatchString(c.Alarm) || !model.ID.MatchString(v.Assignee) || utf8.RuneCountInString(v.Cause) > 2000 || utf8.RuneCountInString(v.FollowUp) > 2000 || strings.TrimSpace(v.FollowUp) == "" {
			transport.Error(w, id, model.Fail(400, "invalid-review"))
			return
		}
		if len(r.Header.Values("If-Match")) != 1 || r.Header.Get("If-Match") != fmt.Sprintf("\"%d\"", v.Version) {
			transport.Error(w, id, model.Fail(412, "stale-version"))
			return
		}
		hash := model.Hash([]any{c, a})
		err := store.Update(r.Context(), s.DB, func(tx *store.Tx) error {
			var prior string
			k := "review-receipt/" + d + id
			if err := tx.Read(k, &prior); err == nil {
				if prior != hash {
					return model.Fail(409, "idempotency-conflict")
				}
				return nil
			} else if !errors.Is(err, store.Missing) {
				return err
			}
			key := d + c.Cluster + "/" + c.Alarm
			_, old, err := load(tx, d, c.Cluster, c.Alarm)
			if err != nil {
				return err
			}
			if old.Version != v.Version {
				return model.Fail(412, "stale-version")
			}
			next := v
			next.Version++
			next.Author = a.Subject
			next.At = s.Now().Unix()
			tx.Put("review/"+key, next)
			tx.Put("review-log/"+key+"/"+id, next)
			tx.Put(k, hash)
			return nil
		})
		if err != nil {
			transport.Error(w, id, err)
			return
		}
		transport.JSON(w, 200, struct{ Version int64 }{v.Version + 1})
	})
}
