package testutil

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Node owns a disposable Redis process. Its control socket and persistent files
// live in a fresh directory. Only replication and cluster tests enable TCP.
type Node struct {
	Client      *redis.Client
	Port        string
	Socket      string
	dir, binary string
	args        []string
	cmd         *exec.Cmd
}

func loopbackPort(t testing.TB) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
}

func NewNode(t testing.TB, tcp bool, extra ...string) *Node {
	t.Helper()
	bin, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("install redis-server to run integration tests")
	}
	n := &Node{dir: t.TempDir(), binary: bin, Port: "0"}
	if tcp {
		n.Port = loopbackPort(t)
	}
	n.Socket = filepath.Join(n.dir, "r.sock")
	n.args = []string{"--bind", "127.0.0.1", "--port", n.Port, "--unixsocket", n.Socket,
		"--save", "", "--dir", n.dir, "--logfile", "server.log", "--repl-diskless-sync-delay", "0"}
	n.args = append(n.args, extra...)
	n.Client = redis.NewClient(&redis.Options{Network: "unix", Addr: n.Socket, MaxRetries: -1, DialerRetries: 1,
		DialTimeout: time.Second, ReadTimeout: 2 * time.Second, WriteTimeout: time.Second, PoolSize: 1, MaxActiveConns: 1})
	t.Cleanup(func() { _ = n.Client.Close(); n.Kill() })
	n.Start(t)
	return n
}

func (n *Node) Start(t testing.TB) {
	t.Helper()
	if n.cmd != nil {
		t.Fatal("node already running")
	}
	n.cmd = exec.Command(n.binary, n.args...)
	n.cmd.Dir = n.dir
	if err := n.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	var err error
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if _, err = os.Stat(n.Socket); err == nil {
			if err = n.Client.Ping(t.Context()).Err(); err == nil {
				return
			}
		}
	}
	log, _ := os.ReadFile(filepath.Join(n.dir, "server.log"))
	t.Fatalf("private Redis did not start: %v\n%s", err, log)
}

func (n *Node) Kill() {
	if n.cmd == nil {
		return
	}
	_ = n.cmd.Process.Kill()
	_ = n.cmd.Wait()
	n.cmd = nil
}

func ClusterNode(t testing.TB) *Node {
	t.Helper()
	bus := loopbackPort(t)
	n := NewNode(t, true, "--cluster-enabled", "yes", "--cluster-port", bus, "--cluster-node-timeout", "1000")
	slots := make([]int, 16384)
	for i := range slots {
		slots[i] = i
	}
	if err := n.Client.ClusterAddSlots(t.Context(), slots...).Err(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(8 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if err := n.Client.Set(t.Context(), "probe", "ok", time.Second).Err(); err == nil {
			return n
		}
	}
	t.Fatal("private cluster did not enter ready state")
	return nil
}
