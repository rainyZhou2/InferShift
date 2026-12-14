package testutil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	client "go.etcd.io/etcd/client/v3"
)

type quorumMember struct {
	id       uint64
	endpoint string
	args     []string
	cmd      *exec.Cmd
}

// Quorum owns three or five loopback members. Its client keeps every endpoint
// throughout failure and recovery, as a service without an operator would.
type Quorum struct {
	Client    *client.Client
	members   []quorumMember
	bin       string
	clusterID uint64
}

func NewQuorum(t *testing.T) *Quorum {
	t.Helper()
	return NewSizedQuorum(t, 3)
}

func NewSizedQuorum(t *testing.T, size int) *Quorum {
	t.Helper()
	if size != 3 && size != 5 {
		t.Fatal("unsupported local quorum size", size)
	}
	q := &Quorum{bin: os.Getenv("ETCD_BIN"), members: make([]quorumMember, size)}
	if q.bin == "" {
		t.Skip("ETCD_BIN is required for quorum integration")
	}
	root := t.TempDir()
	var listeners []net.Listener
	addr := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		return "http://" + l.Addr().String()
	}
	var peers, endpoints, names []string
	for i := range q.members {
		peers = append(peers, addr())
		endpoints = append(endpoints, addr())
		names = append(names, fmt.Sprintf("node%d=%s", i, peers[i]))
	}
	for _, l := range listeners {
		l.Close()
	}
	for i := range q.members {
		name := fmt.Sprintf("node%d", i)
		m := &q.members[i]
		m.endpoint = endpoints[i]
		m.args = []string{"--name", name, "--data-dir", filepath.Join(root, name),
			"--listen-client-urls", m.endpoint, "--advertise-client-urls", m.endpoint,
			"--listen-peer-urls", peers[i], "--initial-advertise-peer-urls", peers[i],
			"--initial-cluster", strings.Join(names, ","), "--log-level", "error"}
		q.start(t, m)
	}
	c, err := client.New(client.Config{Endpoints: endpoints, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	q.Client = c
	t.Cleanup(func() { c.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if _, err := c.Get(ctx, "/test/ready"); err != nil {
		t.Fatal(err)
	}
	q.waitLeader(t)
	return q
}

func (q *Quorum) start(t *testing.T, m *quorumMember) {
	t.Helper()
	cmd := exec.Command(q.bin, m.args...)
	cmd.Stderr = os.Stderr
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GOMAXPROCS=2"}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	m.cmd = cmd
	t.Cleanup(func() {
		if m.cmd == cmd {
			cmd.Process.Kill()
			cmd.Wait()
		}
	})
}

func (q *Quorum) waitLeader(t *testing.T) *quorumMember {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for {
		live := map[uint64]*quorumMember{}
		var leader, term uint64
		agree := true
		for i := range q.members {
			m := &q.members[i]
			if m.cmd == nil {
				continue
			}
			status, err := q.Client.Status(ctx, m.endpoint)
			if err != nil {
				t.Fatal("member status", m.endpoint, err)
			}
			if q.clusterID == 0 {
				q.clusterID = status.Header.ClusterId
			}
			id := status.Header.MemberId
			if id == 0 || live[id] != nil || status.Header.ClusterId != q.clusterID || m.id != 0 && m.id != id {
				t.Fatal("changed or duplicate etcd identity", status.Header)
			}
			if len(live) > 0 && (leader != status.Leader || term != status.RaftTerm) {
				agree = false
			}
			m.id = id
			leader, term, live[id] = status.Leader, status.RaftTerm, m
		}
		if len(live) <= len(q.members)/2 && agree && leader == 0 {
			return nil
		}
		if len(live) > len(q.members)/2 && agree && live[leader] != nil {
			return live[leader]
		}
		select {
		case <-ctx.Done():
			t.Fatalf("no election consensus: live=%d leader=%x term=%d", len(live), leader, term)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// CrashLeader returns the instant just before killing the elected process.
func (q *Quorum) CrashLeader(t *testing.T) time.Time {
	t.Helper()
	leader := q.waitLeader(t)
	if leader == nil {
		t.Fatal("no elected process to crash")
	}
	started := time.Now()
	if err := leader.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	err := leader.cmd.Wait()
	leader.cmd = nil
	var exited *exec.ExitError
	if !errors.As(err, &exited) {
		t.Fatal("leader did not crash", err)
	}
	if next := q.waitLeader(t); next != nil {
		t.Logf("leader %x -> %x in %s", leader.id, next.id, time.Since(started))
	} else {
		t.Logf("lost quorum after leader %x exited", leader.id)
	}
	return started
}

// Restore reuses the crashed members' data directories and checks their IDs.
func (q *Quorum) Restore(t *testing.T) {
	t.Helper()
	for i := range q.members {
		m := &q.members[i]
		if m.cmd == nil {
			q.start(t, m)
		}
	}
	q.waitLeader(t)
}
