package testutil

import (
	"context"
	client "go.etcd.io/etcd/client/v3"
	"infershift/internal/store"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"
)

// Single local temporary member. No inherited ETCD_* settings or external peers.
func LocalEtcd(t *testing.T, bin string) func(string) store.Backend {
	addr := func() net.Listener {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	a, b := addr(), addr()
	endpoint, peer := "http://"+a.Addr().String(), "http://"+b.Addr().String()
	a.Close()
	b.Close()
	cmd := exec.Command(bin, "--name", "local", "--data-dir", t.TempDir(), "--listen-client-urls", endpoint, "--advertise-client-urls", endpoint, "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer, "--initial-cluster", "local="+peer, "--log-level", "error")
	cmd.Env = []string{"PATH=" + os.Getenv("PATH")}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	c, err := client.New(client.Config{Endpoints: []string{endpoint}, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	if _, err := c.Get(ctx, "/test/ready"); err != nil {
		t.Fatal(err)
	}
	return func(role string) store.Backend { return store.Etcd{Client: c, Prefix: "/test/" + role + "/"} }
}
