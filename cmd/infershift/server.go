package main

import (
	"context"
	"crypto/tls"
	"infershift/internal/control"
	"net/http"
	"time"

	"infershift/internal/fleet"
	"infershift/internal/notification"
	"infershift/internal/store"
	"infershift/internal/transport"
)

type healthState struct {
	ready   func() bool
	mode    string
	service *control.Service
	fleet   fleet.ScanMetrics
	index   *notification.MigrationMetrics
	blobs   *store.BlobGC
}

func (h *healthState) probes(ctx context.Context, metrics *transport.Metrics) http.Handler {
	status := http.NewServeMux()
	status.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	probe := func(w http.ResponseWriter, r *http.Request) {
		if ctx.Err() != nil {
			w.WriteHeader(503)
			return
		}
		now := h.service.Now().Unix()
		if r.URL.Path != "/startupz" && (!h.service.Queues.Progressing(h.mode, now) || (h.mode == "planner" || h.mode == "recovery-planner") && !h.fleet.Progressing(now)) {
			w.WriteHeader(503)
			return
		}
		if r.URL.Path == "/readyz" {
			if h.ready != nil && !h.ready() {
				w.WriteHeader(503)
				return
			}
			poll, cancel := context.WithTimeout(r.Context(), time.Second)
			defer cancel()
			if _, err := h.service.DB.Get(poll, "health"); err != nil {
				w.WriteHeader(503)
				return
			}
		}
		w.WriteHeader(200)
	}
	for _, path := range []string{"/startupz", "/readyz", "/workz"} {
		status.HandleFunc("GET "+path, probe)
	}
	status.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		metrics.ServeHTTP(w, r)
		if h.blobs != nil {
			h.blobs.WriteMetrics(w)
		}
		h.service.Queues.WriteMetrics(w)
		if h.mode == "planner" || h.mode == "recovery-planner" {
			h.fleet.WriteMetrics(w, h.service.Now().Unix())
		}
		if h.index != nil {
			h.index.WriteMetrics(w)
		}
	})
	return status
}

func serve(ctx context.Context, addr, probes string, cfg *tls.Config, handler http.Handler, h *healthState) error {
	metrics := &transport.Metrics{}
	status := h.probes(ctx, metrics)
	mux := http.NewServeMux()
	for _, path := range []string{"/livez", "/startupz", "/workz", "/readyz", "/metrics"} {
		mux.Handle(path, status)
	}
	if handler != nil {
		mux.Handle("/", metrics.Instrument(handler))
	}
	main := &http.Server{
		Handler:           mux,
		TLSConfig:         cfg,
		Addr:              addr,
		ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout:       8 * time.Second,
		WriteTimeout:      45 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16384,
	}
	grace := 12 * time.Second
	if h.mode == "edge" {
		main.WriteTimeout = 130 * time.Second
		grace = 130 * time.Second
	}
	closed := make(chan error, 2)
	go func() { closed <- main.ListenAndServeTLS("", "") }()
	var health *http.Server
	if probes != "" {
		health = &http.Server{Handler: status, Addr: probes, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second, IdleTimeout: 10 * time.Second}
		go func() { closed <- health.ListenAndServe() }()
		defer health.Close()
	}
	defer main.Close()
	select {
	case err := <-closed:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), grace)
		defer cancel()
		return main.Shutdown(shutdown)
	}
}
