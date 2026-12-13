// Command email demonstrates separate producers and workers sharing one queue.
// The worker prints deliveries. It never connects to a mail server.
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

type Email struct {
	To string `json:"to"`
}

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
	client := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	defer client.Close()

	q, err := gantry.New[Email](client, "example.email.v1")
	if err != nil {
		return err
	}
	switch {
	case len(args) == 2 && args[0] == "enqueue":
		id, err := q.EnqueueWith(ctx, Email{To: args[1]}, gantry.EnqueueOptions{Delay: time.Second})
		if err != nil {
			return fmt.Errorf("enqueue %s: %w", id, err)
		}
		log.Printf("queued %s", id)
		return nil
	case len(args) == 1 && args[0] == "worker":
		return q.Run(ctx, gantry.WorkerOptions{Concurrency: 4}, func(ctx context.Context, j gantry.Job[Email]) error {
			log.Printf("job=%s attempt=%d welcome %s", j.ID, j.Attempt, j.Payload.To)
			return nil
		})
	default:
		return fmt.Errorf("usage: email worker | email enqueue <recipient>")
	}
}
