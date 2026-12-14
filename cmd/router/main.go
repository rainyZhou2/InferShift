package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	etcd "go.etcd.io/etcd/client/v3"
	"infershift/internal/model"
	"infershift/internal/routing"
	"infershift/internal/store"
)

type config struct {
	Guarded          bool
	Endpoints        []string
	Control, Gateway string
	ClockErrorMS     int64
	Regional         routing.Regional
}

func (c config) validate() error {
	if !c.Guarded || c.ClockErrorMS < 1 || c.ClockErrorMS > 1000 || len(c.Endpoints) < 1 || len(c.Endpoints) > 9 || !routing.Origin(c.Gateway) || !routing.Origin(c.Control) || c.Gateway == c.Control || slices.ContainsFunc(c.Endpoints, func(e string) bool { return !routing.Origin(e) }) {
		return errors.New("invalid regional configuration or Guarded disabled")
	}
	for _, cl := range c.Regional.Clients {
		if (cl.Chat || cl.TokenizerDigest != "") && !c.Regional.Managed && c.Regional.PlanID != "follow" {
			return errors.New("prompt forwarding requires a managed regional plan")
		}
	}
	for _, b := range c.Regional.Backends {
		if b.URL == c.Control || b.URL == c.Gateway || slices.Contains(c.Endpoints, b.URL) {
			return errors.New("engine and administrative origins must be separate")
		}
	}
	return nil
}
func credentials(dir string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(dir+"/tls.crt", dir+"/tls.key")
	if err != nil {
		return nil, err
	}
	ca, err := os.ReadFile(dir + "/ca.crt")
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid CA certificate")
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool, RootCAs: pool}, nil
}
func client(cfg *tls.Config) *http.Transport {
	return &http.Transport{TLSClientConfig: cfg, DialContext: (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 20 * time.Second}).DialContext, TLSHandshakeTimeout: 3 * time.Second, ResponseHeaderTimeout: 30 * time.Second, MaxConnsPerHost: 128, MaxIdleConns: 256, MaxIdleConnsPerHost: 32, IdleConnTimeout: 45 * time.Second, DisableCompression: true, MaxResponseHeaderBytes: 16384}
}
func main() {
	if err := run(); err != nil {
		slog.Error("router stopped", "error", err)
		os.Exit(1)
	}
}
func run() error {
	path := flag.String("config", "/etc/infershift/config.json", "regional configuration")
	dir := flag.String("credentials", "/run/infershift", "mounted credentials")
	listen := flag.String("listen", ":8443", "inference listener")
	probes := flag.String("probes", ":9090", "health listener")
	flag.Parse()
	raw, err := os.ReadFile(*path)
	if err != nil {
		return err
	}
	var c config
	if err = model.Decode(raw, &c); err != nil {
		return err
	}
	if err = c.validate(); err != nil {
		return err
	}
	cfg := map[string]*tls.Config{}
	for _, role := range []string{"service", "etcd", "control", "gateway", "engine"} {
		cfg[role], err = credentials(*dir + "/" + role)
		if err != nil {
			return err
		}
	}
	conn, err := etcd.New(etcd.Config{Endpoints: c.Endpoints, DialTimeout: 3 * time.Second, RejectOldCluster: true, TLS: cfg["etcd"]})
	if err != nil {
		return err
	}
	defer conn.Close()
	db := store.Etcd{Client: conn, Prefix: "/infershift/router/v1/"}
	engines, management, gates := client(cfg["engine"]), client(cfg["control"]), client(cfg["gateway"])
	defer engines.CloseIdleConnections()
	defer management.CloseIdleConnections()
	defer gates.CloseIdleConnections()
	syncer := routing.Remote{Control: c.Control, Transport: management, ClockErrorMS: c.ClockErrorMS, Token: func() (string, error) {
		raw, err := os.ReadFile(*dir + "/control/token")
		return strings.TrimSpace(string(raw)), err
	}}
	gate := routing.Remote{Gateway: c.Gateway, Transport: gates}
	start := time.Now()
	plane, err := routing.NewPlane(c.Regional, db, gate, engines, func() time.Time { return start.Add(time.Since(start)) })
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	wg.Go(func() { syncer.Poll(ctx, plane) })
	collector := &store.BlobGC{}
	wg.Go(func() { collector.Run(ctx, db) })
	return serve(ctx, plane, cfg["service"], *listen, *probes, collector)
}

func serve(ctx context.Context, p *routing.Plane, tlsConfig *tls.Config, listen, probes string, collector *store.BlobGC) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		job, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if ctx.Err() != nil || !p.Ready(job) {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		p.Metrics(w, r)
		collector.WriteMetrics(w)
	})
	status := &http.Server{Addr: probes, Handler: mux, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 3 * time.Second, WriteTimeout: 3 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 8192}
	server := &http.Server{Addr: listen, Handler: p, TLSConfig: tlsConfig, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 8 * time.Second, WriteTimeout: 130 * time.Second, IdleTimeout: 45 * time.Second, MaxHeaderBytes: 16384}
	exit := make(chan error, 2)
	go func() { exit <- status.ListenAndServe() }()
	go func() { exit <- server.ListenAndServeTLS("", "") }()
	defer status.Close()
	defer server.Close()
	select {
	case err := <-exit:
		return err
	case <-ctx.Done():
		drain, stop := context.WithTimeout(context.Background(), 130*time.Second)
		defer stop()
		return server.Shutdown(drain)
	}
}
