package main

import (
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"infershift/internal/api"
	"infershift/internal/application"
	"infershift/internal/compute"
	"infershift/internal/control"
	"infershift/internal/edge"
	"infershift/internal/gateway"
	"infershift/internal/identity"
	"infershift/internal/insights"
	"infershift/internal/issuance"
	"infershift/internal/model"
	"infershift/internal/notification"
	"infershift/internal/planner"
	"infershift/internal/recovery"
	"infershift/internal/store"
	"infershift/internal/transport"
	"strings"
)

func main() {
	if err := run(); err != nil {
		slog.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	mode := flag.String("mode", "api", "api, planner, dispatcher, signer, gateway, edge, publish, replay, backup, archive, archive-traces, share-init, share-export, share-import")
	conf := flag.String("config", "/etc/infershift/config.json", "deployment configuration")
	dir := flag.String("credentials", "/run/infershift", "mounted credentials")
	input := flag.String("bundle", "", "input bundle")
	req := flag.String("evaluation", "", "evaluation request for replay")
	listen := flag.String("listen", ":8443", "HTTPS listener")
	probes := flag.String("probes", "", "optional health and metrics HTTP listener")
	providers := flag.String("provider-ca", "", "outbound TLS trust roots for OIDC and channel providers")
	oidc := flag.String("oidc", "", "OIDC configuration directory")
	channels := flag.String("channels", "", "notification configuration file")
	sink := flag.String("alert-sink", "", "HTTPS notification receiver origin")
	web := flag.String("web", "", "console build directory")
	output := flag.String("output", "", "new backup file or existing archive directory")
	var archive recovery.Options
	flag.StringVar(&archive.Tenant, "tenant", "", "archive tenant")
	flag.StringVar(&archive.Scope, "scope", "", "archive scope")
	flag.IntVar(&archive.Days, "retain-days", 90, "completed audit log retention")
	flag.BoolVar(&archive.Prune, "prune-activity", false, "remove only verified archived activity records")
	pruneTraces := flag.Bool("prune-traces", false, "remove verified archived regional trace indexes only")
	flag.Parse()
	if *pruneTraces && *mode != "archive-traces" || archive.Prune && *mode != "archive" {
		return errors.New("archive mode does not match pruning option")
	}
	if (*mode == "backup" || *mode == "archive" || *mode == "archive-traces") && *output == "" {
		return errors.New("output required")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	var b planner.Bundle
	if *mode == "publish" || *mode == "replay" {
		if err := read(*input, &b); err != nil {
			return err
		}
		if *mode == "replay" {
			var e model.Evaluation
			if err := read(*req, &e); err != nil {
				return err
			}
			if !e.Valid() || e.Mode != "Replay" {
				return errors.New("invalid replay request")
			}
			command, stop := context.WithTimeout(ctx, 30*time.Second)
			defer stop()
			result := planner.Evaluate(command, e, model.Hash(e)[7:39], b, nil, time.Unix(b.Snapshot.AsOf, 0))
			fmt.Println(string(model.Canonical(result)))
			return nil
		}
	}
	var c config
	if err := read(*conf, &c); err != nil {
		return err
	}
	if err := c.validate(*mode); err != nil {
		return err
	}
	if *mode == "api" || *mode == "planner" {
		if err := c.verifyRecovery(*mode, *dir, nil); err != nil {
			return err
		}
	}
	db, err := connect(c, *dir, *mode)
	if err != nil {
		return err
	}
	defer db.Client.Close()
	if *mode == "share-init" || *mode == "share-export" || *mode == "share-import" {
		return transfer(ctx, db, c, *dir, *input, *mode)
	}
	if *mode == "backup" || *mode == "archive" || *mode == "archive-traces" {
		command, stop := context.WithTimeout(ctx, 30*time.Minute)
		defer stop()
		if *mode == "backup" {
			if len(c.Endpoints) != 1 {
				return errors.New("backup requires a single explicit etcd endpoint")
			}
			reader, err := db.Client.Snapshot(command)
			if err != nil {
				return err
			}
			defer reader.Close()
			digest, err := recovery.Snapshot(reader, *output)
			if err == nil {
				fmt.Println(digest)
			}
			return err
		}
		archive.Directory = *output
		collect := recovery.Archive
		if *mode == "archive-traces" {
			collect = recovery.ArchiveTraces
			archive.Prune = *pruneTraces
		}
		n, err := collect(command, &control.Service{DB: db, Now: time.Now}, archive)
		if err == nil {
			fmt.Println(n)
		}
		return err
	}
	if *mode == "publish" {
		command, stop := context.WithTimeout(ctx, 15*time.Second)
		defer stop()
		m, err := control.Publish(command, db, b)
		if err != nil {
			return err
		}
		fmt.Println(string(model.Canonical(m)))
		return nil
	}
	cfg, err := loadTLS(*dir + "/service")
	if err != nil {
		return err
	}
	if err = c.checkSigningIdentity(*mode, cfg.Certificates[0].Leaf); err != nil {
		return err
	}
	start := time.Now()
	clock := func() time.Time { return start.Add(time.Since(start)) }
	s := &control.Service{DB: db, DirectoryOwners: c.DirectoryOwners, StrictObservations: true, Queues: &control.QueueMetrics{}, ValidateTargets: compute.ValidateTargets, Archive: insights.Archive, Now: clock, Trust: c.Trust, Issuer: c.Issuer, KeyID: c.KeyID, Guarded: c.Guarded, Limit: c.Rate}
	status := &healthState{mode: *mode, service: s}
	var handler http.Handler
	var workers sync.WaitGroup
	defer func() { cancel(); workers.Wait() }()
	relay := notification.New(db, clock, *sink, cfg)
	roots := cfg.RootCAs
	if *providers != "" {
		roots = x509.NewCertPool()
		pem, err := os.ReadFile(*providers)
		if err != nil || !roots.AppendCertsFromPEM(pem) {
			return errors.New("invalid outbound CA bundle")
		}
		relay.TrustProviders(roots)
	}
	if *sink != "" || *channels != "" {
		if *sink != "" && !secureURL(*sink) || (*mode != "api" && *mode != "planner") {
			return errors.New("invalid alert configuration")
		}
		if *channels != "" {
			var list []notification.Destination
			if err := read(*channels, &list); err != nil {
				return errors.New("unable to load notification channels")
			}
			if err := relay.Configure(list); err != nil {
				return err
			}
		}
		s.Notify = relay.Queue
		if *mode == "planner" && !c.recovering() {
			status.index = &notification.MigrationMetrics{}
			workers.Go(func() { relay.RunReindex(ctx, status.index) })
			workers.Go(func() { s.Run(ctx, "notify", 4, relay.Deliver) })
		}
	}
	switch *mode {
	case "api":
		pk, err := keyFile[ed25519.PublicKey](*dir+"/identity.pub", x509.ParsePKIXPublicKey)
		if err != nil {
			return err
		}
		var provider *identity.Provider
		if *oidc != "" {
			provider, err = identity.New(s, *oidc, roots)
			if err != nil {
				return err
			}
			workers.Go(func() { application.CleanSessions(ctx, provider) })
		}
		handler = api.Server{Service: s, OIDC: provider, Modules: append(application.Modules(), relay.Register), Auth: api.Auth{PublicKey: pk, Issuer: c.TokenIssuer}}.Handler()
		if c.recovering() {
			handler = recovery.TightenOnly(handler)
		}
		if *web != "" {
			handler, err = transport.WithConsole(handler, *web)
			if err != nil {
				return err
			}
		}
	case "planner":
		if c.recovering() {
			status.mode = "recovery-planner"
		} else {
			workers.Go(func() { application.Run(ctx, s) })
			workers.Go(func() { s.Run(ctx, "plan", 4, s.Compute) })
		}
		workers.Go(func() { s.Fleet().RunMonitored(ctx, &status.fleet) })
	case "dispatcher", "signer":
		client := &http.Client{
			Transport:     &http.Transport{TLSClientConfig: cfg.Clone()},
			Timeout:       3 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		defer client.CloseIdleConnections()
		d := control.Dispatcher{Service: s, Endpoint: gateway.Remote{Client: client, URLs: c.Gateways}}
		var pub ed25519.PublicKey
		if *mode == "dispatcher" && c.SignerURL != "" {
			pub, err = keyFile[ed25519.PublicKey](*dir+"/issuer.pub", x509.ParsePKIXPublicKey)
			if err != nil {
				return err
			}
			signerTLS := cfg.Clone()
			signerTLS.VerifyConnection = func(conn tls.ConnectionState) error {
				if len(conn.VerifiedChains) == 0 || len(conn.VerifiedChains[0]) == 0 {
					return errors.New("unverified signer")
				}
				uris := conn.VerifiedChains[0][0].URIs
				if len(uris) != 1 || uris[0].String() != c.SignerURI {
					return errors.New("wrong signer identity")
				}
				return nil
			}
			signerClient := &http.Client{Transport: &http.Transport{TLSClientConfig: signerTLS}, Timeout: 5 * time.Second, CheckRedirect: client.CheckRedirect}
			defer signerClient.CloseIdleConnections()
			d.VerifyKey = pub
			d.Signer = issuance.Remote{Client: signerClient, Origin: c.SignerURL}
		} else {
			d.Key, err = keyFile[ed25519.PrivateKey](*dir+"/issuer.key", x509.ParsePKCS8PrivateKey)
			if err != nil {
				return err
			}
			pub = d.Key.Public().(ed25519.PublicKey)
		}
		if err := c.verifyRecovery(*mode, *dir, pub); err != nil {
			return err
		}
		if *mode == "signer" {
			handler = issuance.Handler(c.ControllerURI, d)
			break
		}
		workers.Go(func() { s.Run(ctx, "stop", 4, d.Deliver) })
		workers.Go(func() { s.Run(ctx, "deliver", 8, d.Deliver) })
		workers.Go(func() { s.Run(ctx, "watch", 4, d.Monitor) })
	case "edge":
		management, err := loadTLS(*dir + "/control")
		if err != nil {
			return err
		}
		regional, err := loadTLS(*dir + "/regional")
		if err != nil {
			return err
		}
		endpoints := &http.Transport{TLSClientConfig: regional, DisableCompression: true, MaxConnsPerHost: 128, ResponseHeaderTimeout: 120 * time.Second, IdleConnTimeout: 60 * time.Second}
		poller := &http.Transport{TLSClientConfig: management, DisableCompression: true, IdleConnTimeout: 10 * time.Second}
		defer endpoints.CloseIdleConnections()
		defer poller.CloseIdleConnections()
		front, err := edge.New(*c.Edge, db, endpoints, clock)
		if err != nil {
			return err
		}
		workers.Go(func() {
			front.Poll(ctx, poller, func() string {
				b, err := os.ReadFile(*dir + "/control/token")
				if err != nil {
					return ""
				}
				return strings.TrimSpace(string(b))
			})
		})
		status.ready = front.Ready
		handler = front
	case "gateway":
		pk, err := keyFile[ed25519.PublicKey](*dir+"/issuer.pub", x509.ParsePKIXPublicKey)
		if err != nil {
			return err
		}
		if err := c.verifyRecovery(*mode, *dir, pk); err != nil {
			return err
		}
		g := gateway.Gateway{
			RequireLease: true,
			Enabled:      c.Guarded,
			DB:           db,
			Now:          clock,
			Audience:     c.Audience,
			Issuer:       c.Issuer,
			Trust:        c.Trust,
			Keys:         map[string]ed25519.PublicKey{c.KeyID: pk},
			Routes:       c.Routes,
			Skew:         time.Duration(c.ClockErrorMS) * time.Millisecond,
		}
		handler = g.HandlerWithReader(c.ControllerURI, c.IngressURI, c.SignerURI, c.ReconcilerURI)
	default:
		return errors.New("unknown mode")
	}
	// The planner owns maintenance for the shared control namespace.
	if !c.recovering() && (*mode == "planner" || *mode == "gateway" || *mode == "edge") {
		status.blobs = &store.BlobGC{}
		workers.Go(func() { status.blobs.Run(ctx, db) })
	}
	return serve(ctx, *listen, *probes, cfg, handler, status)
}
