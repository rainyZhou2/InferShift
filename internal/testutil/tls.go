package testutil

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

// LocalTLS issues short-lived test identities for loopback connections.
func LocalTLS(t *testing.T) (func(http.Handler) string, func(string) *http.Client) {
	var serial int64
	var ca *x509.Certificate
	var signer ed25519.PrivateKey
	roots := x509.NewCertPool()
	cert := func(role string) tls.Certificate {
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		serial++
		v := &x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature}
		switch role {
		case "ca":
			v.IsCA = true
			v.BasicConstraintsValid = true
			v.KeyUsage |= x509.KeyUsageCertSign
			ca = v
			signer = key
		case "server":
			v.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
			v.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		default:
			v.URIs = []*url.URL{{Scheme: "spiffe", Host: role}}
			v.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		der, err := x509.CreateCertificate(rand.Reader, v, ca, pub, signer)
		if err != nil {
			t.Fatal(err)
		}
		if v.IsCA {
			ca, err = x509.ParseCertificate(der)
			if err != nil {
				t.Fatal(err)
			}
			roots.AddCert(ca)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	}
	cert("ca")
	serve := func(h http.Handler) string {
		s := httptest.NewUnstartedServer(h)
		s.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert("server")}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}
		s.StartTLS()
		t.Cleanup(s.Close)
		return s.URL
	}
	access := func(role string) *http.Client {
		tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{cert(role)}, MinVersion: tls.VersionTLS13}, DisableCompression: true}
		t.Cleanup(tr.CloseIdleConnections)
		return &http.Client{Transport: tr, Timeout: 6 * time.Second}
	}
	return serve, access
}
