package insights

import (
	"fmt"
	"net/http"
	"strconv"

	"infershift/internal/control"
	"infershift/internal/fleet"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/simulation"
	"infershift/internal/transport"
)

func Register(mux *http.ServeMux, s *control.Service) {
	registerPartitions(mux, s)
	for _, route := range []string{
		"GET /v1/insights/partitions",
		"GET /v1/insights/drills", "GET /v1/insights/drills/{id}", "POST /v1/insights/drills", "POST /v1/insights/drills/{id}/stop",
		"GET /v1/insights/jobs",
		"GET /v1/insights/jobs/{id}",
		"GET /v1/insights/candidates/{id}",
		"GET /v1/insights/history",
		"GET /v1/insights/export",
		"GET /v1/insights/forecast",
		"GET /v1/insights/costs",
		"GET /v1/insights/budget", "POST /v1/insights/budget", "POST /v1/insights/invoices",
		"POST /v1/insights/jobs",
		"POST /v1/insights/jobs/{id}/cancel",
		"POST /v1/insights/jobs/{id}/review",
		"POST /v1/insights/jobs/{id}/release",
		"POST /v1/insights/rates",
		"POST /v1/insights/usage",
	} {
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			if id := r.PathValue("id"); id != "" && !model.ID.MatchString(id) {
				transport.Error(w, "", model.Fail(400, "invalid-id"))
				return
			}
			a := platform.Identity(r)
			if !canRun(a) && a.Role != "auditor" && r.Pattern != "POST /v1/insights/usage" {
				transport.Error(w, "", model.Fail(403, "forbidden"))
				return
			}
			if r.Method == http.MethodPost {
				write(w, r, s, a)
				return
			}
			read(w, r, s, a)
		})
	}
}

func parameter(r *http.Request, name string, fallback int64) int64 {
	v := r.URL.Query()[name]
	if len(v) == 0 {
		return fallback
	}
	if len(v) != 1 {
		return -1
	}
	n, err := strconv.ParseInt(v[0], 10, 53)
	if err != nil {
		return -1
	}
	return n
}

func read(w http.ResponseWriter, r *http.Request, s *control.Service, a control.Identity) {
	ctx := r.Context()
	var data any
	var err error
	switch r.Pattern {
	case "GET /v1/insights/partitions":
		data, err = partitionHistory(ctx, s, a)
	case "GET /v1/insights/drills":
		data, err = recentDrills(ctx, s, a)
	case "GET /v1/insights/drills/{id}":
		data, err = readDrill(ctx, s, a, r.PathValue("id"))
	case "GET /v1/insights/jobs":
		data, err = recent(ctx, s, a)
	case "GET /v1/insights/jobs/{id}":
		data, err = detail(ctx, s, a, r.PathValue("id"))
	case "GET /v1/insights/candidates/{id}":
		data, err = previewCandidate(ctx, s, a, r.PathValue("id"))
	case "GET /v1/insights/history":
		data, err = history(ctx, s, a, r.URL.Query().Get("cluster"), parameter(r, "hours", 1))
	case "GET /v1/insights/budget":
		data, err = budgetReport(ctx, s, a, 30)
	case "GET /v1/insights/costs":
		data, err = costs(ctx, s, a, parameter(r, "days", 1))
	case "GET /v1/insights/forecast", "GET /v1/insights/export":
		var rows []fleet.Cluster
		horizon := parameter(r, "horizon", 300)
		if horizon < 1 || horizon > 3600 {
			err = model.Fail(400, "invalid-range")
			break
		}
		rows, err = s.Fleet().List(ctx, platform.Domain(a))
		if err != nil {
			break
		}
		now := s.Now().Unix()
		if r.Pattern == "GET /v1/insights/export" {
			export(w, a, rows, now)
			return
		}
		data, err = predictions(ctx, s, a, rows, now, horizon)
	}
	if err != nil {
		transport.Error(w, "", err)
		return
	}
	transport.JSON(w, 200, data)
}

func write(w http.ResponseWriter, r *http.Request, s *control.Service, a control.Identity) {
	ctx := r.Context()
	key := r.Header.Get("Idempotency-Key")
	reject := func(err error) { transport.Error(w, key, err) }
	if len(r.Header.Values("Idempotency-Key")) != 1 || !model.ID.MatchString(key) {
		reject(model.Fail(400, "invalid-key"))
		return
	}
	parse := func(body any, id *string, version *int64) bool {
		maxBytes := int64(1 << 20)
		if r.Pattern == "POST /v1/insights/usage" {
			maxBytes = 8 << 20
		}
		if err := transport.LimitedBody(w, r, body, maxBytes); err != nil {
			reject(err)
			return false
		}
		if key != *id {
			reject(model.Fail(400, "key-mismatch"))
			return false
		}
		if version != nil && (len(r.Header.Values("If-Match")) != 1 || r.Header.Get("If-Match") != fmt.Sprintf("\"%d\"", *version)) {
			reject(model.Fail(412, "stale-version"))
			return false
		}
		return true
	}
	var data any
	var err error
	status := 200
	switch r.Pattern {
	case "POST /v1/insights/drills":
		var x DrillSpec
		if !parse(&x, &x.RequestID, nil) {
			return
		}
		data, err = startDrill(ctx, s, a, x)
		status = 202
	case "POST /v1/insights/drills/{id}/stop":
		var x Cancel
		if !parse(&x, &x.RequestID, &x.Version) {
			return
		}
		data, err = stopDrill(ctx, s, a, r.PathValue("id"), x)
	case "POST /v1/insights/jobs":
		var x simulation.Experiment
		if !parse(&x, &x.RequestID, nil) {
			return
		}
		data, err = submit(ctx, s, a, x)
		status = 202
	case "POST /v1/insights/jobs/{id}/cancel":
		var x Cancel
		if !parse(&x, &x.RequestID, &x.Version) {
			return
		}
		data, err = cancelJob(ctx, s, a, r.PathValue("id"), x)
	case "POST /v1/insights/jobs/{id}/review":
		var x ReviewRequest
		if !parse(&x, &x.RequestID, &x.Version) {
			return
		}
		data, err = reviewCalibration(ctx, s, a, r.PathValue("id"), x)
	case "POST /v1/insights/jobs/{id}/release":
		var x ReleaseRequest
		if !parse(&x, &x.RequestID, &x.Version) {
			return
		}
		data, err = releaseCalibration(ctx, s, a, r.PathValue("id"), x)
	case "POST /v1/insights/budget":
		var x BudgetChange
		if !parse(&x, &x.RequestID, &x.Version) {
			return
		}
		data, err = saveBudget(ctx, s, a, x)
	case "POST /v1/insights/invoices":
		var x Invoice
		if !parse(&x, &x.RequestID, &x.Version) {
			return
		}
		data, err = recordInvoice(ctx, s, a, x)
	case "POST /v1/insights/rates":
		var x RateChange
		if !parse(&x, &x.RequestID, &x.Version) {
			return
		}
		data, err = SetRate(ctx, s, a, x)
	case "POST /v1/insights/usage":
		var x Usage
		if !parse(&x, &x.RequestID, &x.Version) {
			return
		}
		data, err = Meter(ctx, s, a, x)
	}
	if err != nil {
		reject(err)
		return
	}
	if status == 202 {
		w.Header().Set("Location", r.URL.Path+"/"+key)
	}
	transport.JSON(w, status, data)
}

func export(w http.ResponseWriter, a control.Identity, rows []fleet.Cluster, now int64) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	for _, c := range rows {
		if c.State == "RETIRED" {
			continue
		}
		labels := fmt.Sprintf("{tenant=%q,scope=%q,cluster=%q,pool=%q}", a.Tenant, a.Scope, c.ID, c.Pool)
		value := func(k string, n int64) { fmt.Fprintf(w, "infershift_cluster_%s%s %d\n", k, labels, n) }
		if !c.Fresh(now) {
			value("fresh", 0)
			continue
		}
		m := c.Latest()
		value("fresh", 1)
		if m.Healthy {
			value("healthy", 1)
		} else {
			value("healthy", 0)
		}
		value("sample_timestamp_seconds", m.At)
		value("gpus", m.GPUs)
		value("gpu_util_percent", m.Util)
		value("kv_percent", m.KV)
		value("rps", m.RPS)
		value("active", m.Active)
		flag := func(name string, ok bool) {
			if ok {
				value(name, 1)
			} else {
				value(name, 0)
			}
		}
		flag("latency_valid", m.LatencyValid())
		flag("single_token", m.Latency == "SINGLE_TOKEN")
		if m.TTFT > 0 {
			value("ttft_p99_milliseconds", m.TTFT)
		}
		if m.TPOT > 0 {
			value("tpot_p99_milliseconds", m.TPOT)
		}
	}
}
