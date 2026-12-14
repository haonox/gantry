package redisstore

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/haonox/gantry/internal/protocol"
	"github.com/redis/go-redis/v9"
)

// The child has its own Redis connection and is killed at a known
// boundary. Make the lease due only after the process has actually exited.
func TestWorkerCrash(t *testing.T) {
	if socket := os.Getenv("GANTRY_TEST_CHILD_SOCKET"); socket != "" {
		c := redis.NewClient(&redis.Options{Network: "unix", Addr: socket, MaxRetries: -1})
		defer c.Close()
		s := New(c, "default", "test")
		batch, err := s.Poll(t.Context(), time.Minute, protocol.DeadRetention{}, 4)
		if err != nil || len(batch.Deliveries) != 2 {
			t.Fatal(batch, err)
		}
		if os.Getenv("GANTRY_TEST_START") == "running" {
			start(t, s, batch.Deliveries[0], 1)
		}
		fmt.Println("claimed")
		<-t.Context().Done()
		return
	}
	for _, phase := range []string{"leased", "running"} {
		t.Run(phase, func(t *testing.T) {
			c, s := fixture(t, 2)
			if _, err := s.Enqueue(t.Context(), protocol.Message{ID: "sibling", Task: "test", Timeout: time.Second, MaxAttempts: 1}); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWorkerCrash$")
			cmd.Env = append(os.Environ(), "GANTRY_TEST_CHILD_SOCKET="+c.Options().Addr, "GANTRY_TEST_START="+phase)
			cmd.Stderr = os.Stderr
			pipe, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			watchdog := time.AfterFunc(5*time.Second, func() { _ = cmd.Process.Kill() })
			defer watchdog.Stop()
			line, err := bufio.NewReader(pipe).ReadString('\n')
			killErr := cmd.Process.Kill()
			waitErr := cmd.Wait()
			if err != nil || killErr != nil || waitErr == nil || line != "claimed\n" {
				t.Fatal(line, err, killErr, waitErr)
			}
			if got := c.HGet(t.Context(), s.prefix+"phases", "j").Val(); got != phase {
				t.Fatal(got)
			}
			if err := c.ZAddXX(t.Context(), s.prefix+"leases", redis.Z{Member: "j"}, redis.Z{Member: "sibling"}).Err(); err != nil {
				t.Fatal(err)
			}
			batch, err := s.Poll(t.Context(), time.Minute, protocol.DeadRetention{}, 4)
			if err != nil || len(batch.Deliveries) != 2 {
				t.Fatal(batch, err)
			}
			for _, d := range batch.Deliveries {
				if d.Recoveries != 1 || d.Deliveries != 2 {
					t.Fatal(d)
				}
				want := 1
				if d.ID == "j" && phase == "running" {
					want = 2
				}
				start(t, s, d, want)
				if d.ID == "j" {
					checkState(t, c, s, "running", d.Token)
				}
			}
		})
	}
}
