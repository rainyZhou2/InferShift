package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"

	"infershift/internal/compute"
	"infershift/internal/compute/engine"
	"infershift/internal/model"
)

type Config struct {
	SiteDir, MetricsURL, MetricsCredentials, Runtimes string
	Cluster, Namespace, ControlURL, Credentials       string
	Apply                                             bool
	Images, CIDRs                                     []string
}

type endpoint struct {
	base, token string
	client      *http.Client
}

var missing = errors.New("object does not exist")

func client(t *tls.Config) *http.Client {
	return &http.Client{
		Transport:     &http.Transport{TLSClientConfig: t, MaxConnsPerHost: 8, MaxIdleConns: 16, IdleConnTimeout: 30 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Timeout:       6 * time.Second,
	}
}

func connect(base, dir string, mtls bool) (endpoint, error) {
	roots := x509.NewCertPool()
	ca, err := os.ReadFile(dir + "/ca.crt")
	if err != nil {
		return endpoint{}, err
	}
	if !roots.AppendCertsFromPEM(ca) {
		return endpoint{}, errors.New("invalid trust bundle")
	}
	t := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	if mtls {
		t.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := tls.LoadX509KeyPair(dir+"/tls.crt", dir+"/tls.key")
			return &cert, err
		}
	}
	return endpoint{base: base, token: dir + "/token", client: client(t)}, nil
}

func (e endpoint) call(ctx context.Context, method, path string, body, out any, h compute.Header) error {
	var raw []byte
	if body != nil {
		raw = model.Canonical(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, e.base+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	if e.token != "" {
		token, err := os.ReadFile(e.token)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(token)))
	}
	if h.RequestID != "" {
		req.Header.Set("Idempotency-Key", h.RequestID)
		req.Header.Set("If-Match", fmt.Sprintf("\"%d\"", h.Version))
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if method == "PATCH" {
		req.Header.Set("Content-Type", "application/merge-patch+json")
	}
	res, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode == 404 {
		return missing
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("%s %s status %d", method, path, res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, 8<<20+1))
	if err != nil {
		return err
	}
	if len(data) > 8<<20 {
		return errors.New("response too large")
	}
	if b, ok := out.(*string); ok {
		*b = string(data)
		return nil
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(data, out)
}
func (e endpoint) get(ctx context.Context, path string, out any) error {
	return e.call(ctx, "GET", path, nil, out, compute.Header{})
}

func trustedEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.RawQuery == "" && u.Fragment == "" && (u.Path == "" || u.Path == "/")
}
func New(cfg Config) (*Agent, error) {
	if !trustedEndpoint(cfg.ControlURL) || !model.ID.MatchString(cfg.Cluster) || !model.ID.MatchString(cfg.Namespace) {
		return nil, errors.New("invalid cluster, namespace or HTTPS endpoint")
	}
	if cfg.Apply && (len(cfg.Images) == 0 || len(cfg.CIDRs) == 0) {
		return nil, errors.New("write mode requires image and pod network allowlists")
	}
	site := &engine.Site{Schema: 1, Apply: cfg.Apply, Images: cfg.Images}
	if cfg.Runtimes != "" && model.Decode([]byte(cfg.Runtimes), &site.Runtimes) != nil || !site.Valid() {
		return nil, errors.New("invalid runtime manifest")
	}
	var metrics *endpoint
	if cfg.MetricsURL != "" {
		if cfg.SiteDir != "" || !trustedEndpoint(cfg.MetricsURL) || cfg.MetricsCredentials == "" || cfg.MetricsCredentials == cfg.Credentials {
			return nil, errors.New("metrics require a separate HTTPS reader")
		}
		ep, err := connect(strings.TrimSuffix(cfg.MetricsURL, "/"), cfg.MetricsCredentials, false)
		if err != nil {
			return nil, err
		}
		metrics = &ep
	}
	var networks []netip.Prefix
	for _, raw := range cfg.CIDRs {
		p, err := netip.ParsePrefix(raw)
		if err != nil || p.Bits() == 0 {
			return nil, errors.New("invalid pod network")
		}
		networks = append(networks, p)
	}
	control, err := connect(strings.TrimSuffix(cfg.ControlURL, "/"), cfg.Credentials, true)
	if err != nil {
		return nil, err
	}
	api, err := connect("https://kubernetes.default.svc", "/var/run/secrets/kubernetes.io/serviceaccount", false)
	if err != nil {
		return nil, err
	}
	return &Agent{cluster: cfg.Cluster, control: control, k: kube{siteDir: cfg.SiteDir, site: site, metrics: metrics, endpoint: api, namespace: cfg.Namespace, apply: cfg.Apply, images: cfg.Images, networks: networks, pods: client(nil)}}, nil
}
