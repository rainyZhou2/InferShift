package main

import (
	"crypto/x509"
	"net/url"
	"testing"
)

func TestSignerConfiguration(t *testing.T) {
	c := config{SignerURI: "spiffe://local/signer", ControllerURI: "spiffe://local/controller",
		SignerURL: "https://signer:8443", KeyID: "key", Issuer: "manager", Trust: 1, Rate: 1, ClockErrorMS: 100,
		Endpoints: []string{"https://etcd:2379"}, Gateways: map[string]string{"gw": "https://gw:8443"}}
	signer, _ := url.Parse(c.SignerURI)
	controller, _ := url.Parse(c.ControllerURI)
	for _, role := range []string{"signer", "dispatcher"} {
		if err := c.validate(role); err != nil {
			t.Fatal(err)
		}
		for _, bad := range []func(*config){
			func(c *config) { c.SignerURI = c.ControllerURI }, func(c *config) { c.SignerURI = "" }, func(c *config) { c.SignerURL = "" }, func(c *config) { c.SignerURL = "http://insecure" }, func(c *config) { c.SignerURI += "?" },
		} {
			x := c
			bad(&x)
			if x.validate(role) == nil {
				t.Fatalf("accepted invalid %s config %#v", role, x)
			}
		}
		for _, uris := range [][]*url.URL{nil, {signer}, {controller}, {signer, controller}} {
			ok := len(uris) == 1 && (uris[0] == signer) == (role == "signer")
			if (c.checkSigningIdentity(role, &x509.Certificate{URIs: uris}) == nil) != ok {
				t.Fatal(role, uris)
			}
		}
	}
}
