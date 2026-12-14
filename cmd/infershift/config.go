package main

import (
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	client "go.etcd.io/etcd/client/v3"
	"infershift/internal/edge"
	"infershift/internal/gateway"
	"infershift/internal/model"
	"infershift/internal/store"
)

type config struct {
	SignerURL                                                       string            `json:",omitempty"`
	SignerURI                                                       string            `json:",omitempty"`
	DirectoryOwners                                                 map[string]string `json:",omitempty"`
	Edge                                                            *edge.Config      `json:",omitempty"`
	RecoveryReviewer, RecoveryDigest                                string            `json:",omitempty"`
	Cell                                                            string            `json:",omitempty"`
	ReconcilerURI                                                   string            `json:",omitempty"`
	Endpoints                                                       []string
	Guarded                                                         bool
	Trust, Rate, ClockErrorMS                                       int64
	Issuer, KeyID, TokenIssuer, Audience, ControllerURI, IngressURI string
	Gateways                                                        map[string]string
	Routes                                                          map[string]gateway.Route
}

func read(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err = model.Decode(b, v); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

func secureURL(v string) bool {
	u, err := url.Parse(v)
	return err == nil && u.Scheme == "https" && u.Hostname() != "" && u.User == nil && u.Path == "" && u.RawQuery == "" && u.Fragment == ""
}

func (c config) validate(mode string) error {
	invalid := errors.New("invalid deployment configuration")
	for tenant, grant := range c.DirectoryOwners {
		scope, subject, ok := strings.Cut(grant, "/")
		if !ok || !model.ID.MatchString(tenant) || !model.ID.MatchString(scope) || !model.ID.MatchString(subject) {
			return invalid
		}
	}
	if (mode == "edge") != (c.Edge != nil) || mode == "edge" && !c.Guarded {
		return invalid
	}
	if c.recovering() && (c.Guarded || !model.ID.MatchString(c.RecoveryReviewer) || !model.Digest.MatchString(c.RecoveryDigest) || mode != "api" && mode != "planner" && mode != "dispatcher" && mode != "gateway" && mode != "signer") {
		return invalid
	}
	if len(c.Endpoints) == 0 ||
		!model.ID.MatchString(c.KeyID) ||
		!model.ID.MatchString(c.Issuer) ||
		c.Rate < 1 ||
		c.Trust < 1 ||
		c.ClockErrorMS < 1 ||
		c.ClockErrorMS > 1000 {
		return invalid
	}
	for _, ep := range c.Endpoints {
		if !secureURL(ep) {
			return invalid
		}
	}
	if mode == "api" && c.TokenIssuer == "" {
		return invalid
	}
	if c.SignerURI != "" {
		u, err := url.Parse(c.SignerURI)
		if err != nil || u.Scheme != "spiffe" || u.ForceQuery || strings.Contains(c.SignerURI, "#") || u.Port() != "" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || c.SignerURI == c.ControllerURI || c.SignerURI == c.IngressURI || c.SignerURI == c.ReconcilerURI {
			return invalid
		}
	}
	if c.SignerURL != "" && (!secureURL(c.SignerURL) || c.SignerURI == "" || c.ControllerURI == "") || mode == "signer" && c.SignerURL == "" || mode == "dispatcher" && c.SignerURI != "" && c.SignerURL == "" {
		return invalid
	}
	if (mode == "dispatcher" || mode == "signer") && len(c.Gateways) == 0 {
		return invalid
	}
	for k, v := range c.Gateways {
		if !model.ID.MatchString(k) || !secureURL(v) {
			return invalid
		}
	}
	if mode == "gateway" {
		if !model.ID.MatchString(c.Audience) || c.ControllerURI == "" || c.IngressURI == "" || c.IngressURI == c.ControllerURI || len(c.Routes) == 0 {
			return invalid
		}
		for k, v := range c.Routes {
			parts := strings.Split(k, "/")
			if v.RequireProof && (c.ReconcilerURI == "" || c.ReconcilerURI == c.ControllerURI || c.ReconcilerURI == c.IngressURI) || len(parts) != 3 ||
				parts[0] != c.Audience ||
				!model.ID.MatchString(parts[1]) ||
				!model.ID.MatchString(parts[2]) ||
				!model.ID.MatchString(v.Scope) ||
				!model.ID.MatchString(v.Config) ||
				v.MaxRPS < 1 ||
				v.MaxInFlight < 1 {
				return invalid
			}
		}
	}
	return nil
}

func (c config) checkSigningIdentity(mode string, leaf *x509.Certificate) error {
	if c.SignerURL == "" || mode != "signer" && mode != "dispatcher" {
		return nil
	}
	expected := c.ControllerURI
	if mode == "signer" {
		expected = c.SignerURI
	}
	if leaf == nil || len(leaf.URIs) != 1 || leaf.URIs[0].String() != expected {
		return errors.New("service certificate does not match signing role")
	}
	return nil
}

func loadTLS(dir string) (*tls.Config, error) {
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
	if cert.Leaf == nil {
		cert.Leaf, err = x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			return nil, err
		}
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, RootCAs: pool, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert}, nil
}

func keyFile[T ed25519.PrivateKey | ed25519.PublicKey](path string, parse func([]byte) (any, error)) (T, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(b)
	if block == nil {
		return nil, errors.New("invalid PEM")
	}
	k, err := parse(block.Bytes)
	if err != nil {
		return nil, err
	}
	typed, ok := k.(T)
	if !ok {
		return nil, errors.New("expected Ed25519 key")
	}
	return typed, nil
}

func connect(c config, dir, mode string) (store.Etcd, error) {
	cfg, err := loadTLS(dir + "/etcd")
	if err != nil {
		return store.Etcd{}, err
	}
	conn, err := client.New(client.Config{Endpoints: c.Endpoints, TLS: cfg, DialTimeout: 4 * time.Second, RejectOldCluster: true})
	prefix := "/infershift/control/v1/"
	if mode == "edge" {
		prefix = "/infershift/edge/v1/"
	} else if mode == "gateway" {
		prefix = "/infershift/region/v1/"
	} else if mode == "archive-traces" {
		prefix = "/infershift/router/v1/"
	}
	return store.Etcd{Client: conn, Prefix: prefix}, err
}
