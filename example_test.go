package gantry_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	"github.com/haonox/gantry"
	"github.com/redis/go-redis/v9"
)

type Welcome struct {
	To string `json:"to"`
}

var welcome = gantry.Define[Welcome]("email.welcome.v1")

func ExampleTask_EnqueueWith() {
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379", MaxRetries: -1})
	defer rdb.Close()
	q := gantry.NewClient(rdb).Queue("mail")

	id, err := welcome.EnqueueWith(context.Background(), q, Welcome{To: "alice@example.com"},
		gantry.EnqueueOptions{IdempotencyKey: "signup/42"})
	if err != nil {
		log.Print(err)
		return
	}
	fmt.Println(id)
}

func ExampleNewWorker() {
	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379", MaxRetries: -1})
	defer rdb.Close()
	q := gantry.NewClient(rdb).Queue("mail")

	w, err := gantry.NewWorker(q, gantry.WorkerOptions{Concurrency: 4},
		welcome.Handle(func(ctx context.Context, job gantry.Job[Welcome]) error {
			log.Printf("job=%s attempt=%d to=%s", job.ID, job.Attempt, job.Payload.To)
			return nil
		}),
	)
	if err != nil {
		log.Print(err)
		return
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	// Press Ctrl+C to stop intake and drain active jobs.
	if err := w.Run(ctx); err != nil {
		log.Print(err)
	}
}
