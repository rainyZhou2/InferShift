package activity

import (
	"context"
	"fmt"
	"infershift/internal/control"
	"infershift/internal/model"
	"infershift/internal/platform"
	"infershift/internal/store"
	"infershift/internal/transport"
	"log/slog"
	"net/http"
	"regexp"
	"strings"
	"time"
)

type Record struct {
	Trace, Span, RequestID, Actor, Role, Method, Path string
	At, DurationMS                                    int64
	Status                                            int
}
type Page struct {
	Rows []Record
	Next string
}

var traceID = regexp.MustCompile("^[0-9a-f]{32}$")
var cursor = regexp.MustCompile("^[0-9]{16}-[a-f0-9]{32}$")

type recorder struct {
	http.ResponseWriter
	code int
}

func (r *recorder) WriteHeader(status int)      { r.code = status; r.ResponseWriter.WriteHeader(status) }
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }
func Observe(s *control.Service, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a := platform.Identity(r)
		trace := r.Header.Get("X-Trace-Id")
		if !traceID.MatchString(trace) {
			trace = model.NewID()
		}
		w.Header().Set("X-Trace-Id", trace)
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			h.ServeHTTP(w, r)
			return
		}
		request := r.Header.Get("Idempotency-Key")
		if !model.ID.MatchString(request) {
			request = ""
		}
		start := s.Now()
		v := Record{Trace: trace, Span: model.NewID(), RequestID: request, Actor: a.Subject, Role: a.Role, At: start.Unix(), Path: r.URL.Path, Method: r.Method}
		if len(v.Path) > 256 {
			v.Path = "/redacted"
		}
		key := fmt.Sprintf("activity/%s%016d-%s", platform.Domain(a), model.MaxInt-start.UnixMilli(), v.Span)
		if err := store.Update(r.Context(), s.DB, func(tx *store.Tx) error { tx.Put(key, v); return nil }); err != nil {
			transport.Error(w, request, err)
			return
		}
		capture := &recorder{w, 200}
		h.ServeHTTP(capture, r)
		v.DurationMS = max(0, s.Now().Sub(start).Milliseconds())
		v.Status = capture.code
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), time.Second)
		defer cancel()
		if err := store.Update(ctx, s.DB, func(tx *store.Tx) error { tx.Put(key, v); return nil }); err != nil {
			slog.Error("trace completion not confirmed", "span", v.Span)
		}
	})
}
func Search(ctx context.Context, s *control.Service, a control.Identity, q, after string) (Page, error) {
	out := Page{Rows: []Record{}}
	if a.Role != "operator" && a.Role != "auditor" && a.Role != "sre" {
		return out, model.Fail(403, "forbidden")
	}
	if len(q) > 128 || after != "" && !cursor.MatchString(after) {
		return out, model.Fail(400, "invalid-filter")
	}
	prefix := "activity/" + platform.Domain(a)
	if after != "" {
		after = prefix + after
	}
	for range 8 {
		keys, err := s.DB.Scan(ctx, prefix, after, 64)
		if err != nil {
			return out, err
		}
		rows, err := store.Many[Record](ctx, s.DB, "", keys)
		if err != nil {
			return out, err
		}
		for _, k := range keys {
			after = k
			v, ok := rows[k]
			if ok && strings.Contains(strings.Join([]string{v.Role, v.Trace, v.Actor, v.RequestID, v.Path, fmt.Sprint(v.Status)}, " "), q) {
				out.Rows = append(out.Rows, v)
			}
			if len(out.Rows) == 50 {
				out.Next = after[len(prefix):]
				return out, nil
			}
		}
		if len(keys) < 64 {
			return out, nil
		}
	}
	out.Next = after[len(prefix):]
	return out, nil
}
func Register(mux *http.ServeMux, s *control.Service) {
	mux.HandleFunc("GET /v1/activity", func(w http.ResponseWriter, r *http.Request) {
		out, err := Search(r.Context(), s, platform.Identity(r), r.URL.Query().Get("q"), r.URL.Query().Get("after"))
		if err != nil {
			transport.Error(w, "", err)
			return
		}
		transport.JSON(w, 200, out)
	})
}
