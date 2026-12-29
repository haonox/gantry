// Command email demonstrates two task types, exact routes and explicit queues.
// Workers print deliveries without connecting to a mail server.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/haonox/gantry"
	"github.com/redis/go-redis/v9"
)

type Welcome struct {
	To string `json:"to"`
}

type Receipt struct {
	Order string `json:"order"`
	To    string `json:"to"`
}

var (
	welcome = gantry.Define[Welcome]("email.welcome.v1")
	receipt = gantry.DefineWith[Receipt]("email.receipt.v1", gantry.TaskOptions{
		MaxAttempts: 3, Timeout: 10 * time.Second,
	})
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	defer rdb.Close()
	client, err := gantry.NewClientWith(rdb, gantry.ClientOptions{
		Namespace: "example",
		Routes:    []gantry.Route{welcome.RouteTo("mail"), receipt.RouteTo("mail")},
	})
	if err != nil {
		return err
	}

	var id string
	switch {
	case len(args) == 2 && args[0] == "welcome":
		id, err = welcome.Enqueue(ctx, client, Welcome{To: args[1]})
	case len(args) == 2 && args[0] == "urgent":
		id, err = welcome.Enqueue(ctx, client.Queue("urgent"), Welcome{To: args[1]})
	case len(args) == 3 && args[0] == "receipt":
		order := args[1]
		id, err = receipt.EnqueueWith(ctx, client, Receipt{Order: order, To: args[2]}, gantry.EnqueueOptions{
			IdempotencyKey: "receipt/" + order,
			Delay:          time.Second,
		})
	case len(args) == 4 && args[0] == "cancel" && (args[1] == "mail" || args[1] == "urgent"):
		generation, err := strconv.ParseInt(args[3], 10, 64)
		if err != nil || generation < 1 {
			return errors.New("expected a positive generation")
		}
		q := client.Queue(args[1])
		query, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		ok, err := q.Cancel(query, args[2], generation)
		switch {
		case errors.Is(err, gantry.ErrConflict):
			return fmt.Errorf("job is running, dead or in a different generation: %w", err)
		case errors.Is(err, gantry.ErrOutcomeUnknown):
			return fmt.Errorf("cancellation unconfirmed for job=%s generation=%d: %w", args[2], generation, err)
		case err != nil:
			return err
		case !ok:
			log.Print("no job or matching cancellation receipt, outcome unknown")
		default:
			log.Printf("cancellation confirmed for job=%s generation=%d", args[2], generation)
		}
		return nil
	case len(args) == 3 && args[0] == "inspect" && (args[1] == "mail" || args[1] == "urgent"):
		q := client.Queue(args[1])
		query, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		info, found, err := q.Inspect(query, args[2])
		if err != nil {
			return fmt.Errorf("inspect job: %w", err)
		}
		if !found {
			log.Printf("queue=%s no retained job with this ID, outcome unknown", q.Name())
			return nil
		}
		log.Printf("job=%s queue=%s task=%s state=%s generation=%d attempts=%d/%d deliveries=%d recoveries=%d",
			info.ID, info.Queue, info.Task, info.State, info.Generation, info.Attempts, info.MaxAttempts, info.Deliveries, info.Recoveries)
		switch info.State {
		case gantry.StateReady:
			log.Printf("ready_since=%s", info.ReadySince)
		case gantry.StateScheduled, gantry.StateRetrying:
			log.Printf("due_at=%s", info.DueAt)
		case gantry.StateLeased, gantry.StateRunning:
			log.Printf("lease_expires_at=%s", info.LeaseExpiresAt)
		case gantry.StateDead:
			log.Printf("failed_at=%s", info.FailedAt)
		}
		return nil
	case len(args) == 2 && args[0] == "stats" && (args[1] == "mail" || args[1] == "urgent"):
		q := client.Queue(args[1])
		query, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		st, err := q.Stats(query)
		if err != nil {
			return fmt.Errorf("inspect %s: %w", q.Name(), err)
		}
		log.Printf("queue=%s ready=%d scheduled=%d retrying=%d leased=%d running=%d dead=%d",
			q.Name(), st.Ready, st.Scheduled, st.Retrying, st.Leased, st.Running, st.Dead)
		log.Printf("ready_age=%s due=%d lag=%s expired_leases=%d dead_age=%s",
			st.OldestReadyAge, st.Due, st.DueLag, st.ExpiredLeases, st.OldestDeadAge)
		// Example alert thresholds. Monitoring does not claim or discard jobs.
		if st.OldestReadyAge > time.Minute || st.DueLag > time.Minute || st.ExpiredLeases > 0 || st.Dead >= 100 {
			log.Print("check queue capacity and worker health")
		}
		return nil
	case len(args) == 2 && args[0] == "worker" && (args[1] == "mail" || args[1] == "urgent"):
		w, err := gantry.NewWorker(client.Queue(args[1]), gantry.WorkerOptions{Concurrency: 4, ClaimBatchSize: 4},
			welcome.Handle(func(_ context.Context, j gantry.Job[Welcome]) error {
				log.Printf("job=%s queue=%s attempt=%d welcome %s", j.ID, j.Queue, j.Attempt, j.Payload.To)
				return nil
			}),
			receipt.Handle(func(_ context.Context, j gantry.Job[Receipt]) error {
				log.Printf("job=%s queue=%s attempt=%d receipt %s for %s", j.ID, j.Queue, j.Attempt, j.Payload.Order, j.Payload.To)
				return nil
			}),
		)
		if err != nil {
			return err
		}
		err = w.Run(ctx)
		stats := w.Stats()
		log.Printf("claims=%d confirmed=%d receipt_hits=%d canceled=%d retries=%d lost_leases=%d in_flight=%d",
			stats.Claims, stats.Confirmed, stats.ReceiptHits, stats.Canceled, stats.StorageRetries, stats.LeaseLosses, stats.InFlight)
		return err
	default:
		return fmt.Errorf("usage: email worker <mail|urgent> | stats <mail|urgent> | inspect <mail|urgent> <job-id> | cancel <mail|urgent> <job-id> <generation> | welcome <recipient> | urgent <recipient> | receipt <order> <recipient>")
	}
	if err != nil {
		if id != "" {
			return fmt.Errorf("enqueue candidate %s: %w", id, err)
		}
		return fmt.Errorf("enqueue: %w", err)
	}
	log.Printf("job=%s", id)
	return nil
}
