package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"infershift/internal/compute/agent"
	"infershift/internal/compute/engine"
)

func list(name string) []string {
	return strings.FieldsFunc(os.Getenv(name), func(r rune) bool { return r == ',' || r == ' ' || r == '\n' })
}
func main() {
	if len(os.Args) > 1 {
		if len(os.Args) != 4 || os.Args[1] != "verify-artifact" {
			os.Exit(2)
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		check, cancel := context.WithTimeout(ctx, 30*time.Minute)
		defer cancel()
		if err := engine.VerifyFiles(check, "/models", os.Args[2], os.Args[3]); err != nil {
			slog.Error("artifact verification failed", "error", err)
			os.Exit(1)
		}
		return
	}
	cfg := agent.Config{
		SiteDir: os.Getenv("INFERSHIFT_SITE_DIR"), MetricsURL: os.Getenv("PROMETHEUS_URL"), MetricsCredentials: "/etc/infershift-metrics", Runtimes: os.Getenv("INFERSHIFT_RUNTIMES"),
		Cluster: os.Getenv("CLUSTER_ID"), Namespace: os.Getenv("NAMESPACE"), ControlURL: os.Getenv("CONTROL_URL"), Credentials: "/etc/infershift",
		Apply: os.Getenv("INFERSHIFT_APPLY") == "true", Images: list("ALLOWED_IMAGES"), CIDRs: list("POD_CIDRS"),
	}
	app, err := agent.New(cfg)
	if err != nil {
		slog.Error("agent configuration invalid", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	srv := &http.Server{Addr: ":8091", Handler: http.HandlerFunc(app.Health), ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second, IdleTimeout: 10 * time.Second}
	done := make(chan struct{})
	go func() { defer close(done); app.Run(ctx) }()
	failures := make(chan error, 1)
	go func() { failures <- srv.ListenAndServe() }()
	select {
	case <-ctx.Done():
	case err = <-failures:
		if !errors.Is(err, http.ErrServerClosed) {
			slog.Error("agent probe server failed", "error", err)
		}
		stop()
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		slog.Error("probe shutdown failed", "error", err)
	}
	select {
	case <-done:
	case <-shutdown.Done():
		slog.Error("agent shutdown timed out")
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		os.Exit(1)
	}
}
