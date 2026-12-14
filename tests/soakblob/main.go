// This test-only probe runs inside the soak's temporary mTLS directory.
// It never revokes a lease or deletes a key. Only the planner can collect.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"time"

	client "go.etcd.io/etcd/client/v3"
	"infershift/internal/store"
)

func main() {
	endpoint := flag.String("endpoint", "", "isolated loopback member")
	prior := flag.String("previous", "", "digest due for readback")
	stage := flag.Bool("stage", false, "lose one publish compare")
	flag.Parse()
	if err := probe(*endpoint, *prior, *stage); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func probe(endpoint, prior string, stage bool) error {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme != "https" || u.Hostname() != "127.0.0.1" || u.Port() == "" || u.User != nil || u.Path != "" {
		return errors.New("expected a local soak endpoint")
	}
	cert, err := tls.LoadX509KeyPair("ingress/tls.crt", "ingress/tls.key")
	if err != nil {
		return err
	}
	pem, err := os.ReadFile("ca.crt")
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return errors.New("invalid soak CA")
	}
	conn, err := client.New(client.Config{Endpoints: []string{endpoint}, DialTimeout: 2 * time.Second,
		TLS: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, Certificates: []tls.Certificate{cert}}})
	if err != nil {
		return err
	}
	defer conn.Close()
	db := store.Etcd{Client: conn, Prefix: "/infershift/control/v1/"}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	const key = "soak/never-publish"
	check := func(d string, pending bool) error {
		if _, err := hex.DecodeString(d); err != nil || len(d) != 64 {
			return errors.New("invalid probe digest")
		}
		r, err := conn.Txn(ctx).Then(client.OpGet(db.Prefix+key),
			client.OpGet(db.Prefix+"@blob-gc/pending/"+d),
			client.OpGet(db.Prefix+"@blob/"+d+"/", client.WithPrefix(), client.WithKeysOnly())).Commit()
		if err != nil {
			return err
		}
		tickets := r.Responses[1].GetResponseRange().Count
		blocks := r.Responses[2].GetResponseRange().Count
		if r.Responses[0].GetResponseRange().Count != 0 || pending && (tickets != 1 || blocks < 2) || !pending && (tickets != 0 || blocks != 0) {
			return errors.New("unexpected publication or incomplete blob lifecycle")
		}
		return nil
	}
	if prior != "" {
		if err := check(prior, false); err != nil {
			return err
		}
	}
	if !stage {
		return nil
	}
	// Random bytes stay uncompressed so we can verify this exact digest.
	body := make([]byte, 1100000)
	rand.Read(body)
	body[0] = '!'
	d := fmt.Sprintf("%x", sha256.Sum256(body))
	ok, err := db.Commit(ctx, map[string]int64{key: 1}, map[string][]byte{key: body})
	if err != nil {
		return err
	}
	if ok {
		return errors.New("unexpected probe success")
	}
	if err := check(d, true); err != nil {
		return err
	}
	fmt.Println(d)
	return nil
}
