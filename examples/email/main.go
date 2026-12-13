// Command email demonstrates two task types, exact routes and explicit queues.
// Workers print deliveries without connecting to a mail server.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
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
	case len(args) == 2 && args[0] == "worker" && (args[1] == "mail" || args[1] == "urgent"):
		w, err := gantry.NewWorker(client.Queue(args[1]), gantry.WorkerOptions{Concurrency: 4},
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
		return w.Run(ctx)
	default:
		return fmt.Errorf("usage: email worker <mail|urgent> | welcome <recipient> | urgent <recipient> | receipt <order> <recipient>")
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
