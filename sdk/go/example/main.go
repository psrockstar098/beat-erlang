package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	beat "github.com/psrockstar098/beat-erlang/sdk/go"
)

func main() {
	addr := "127.0.0.1:5555"
	if len(os.Args) > 1 {
		addr = os.Args[1]
	}
	ctx := context.Background()

	// Single client with opt-in dial backoff (never retries writes).
	c, err := beat.DialWithBackoff(ctx, addr,
		beat.Options{Timeout: 5 * time.Second}, beat.DefaultBackoff())
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	if err := c.SetContext(ctx, "greeting", "hello"); err != nil {
		log.Fatal(err)
	}

	// Pipeline via the Batch builder: one write, ordered results.
	b := beat.NewBatch(3)
	b.Incr("visits").Get("greeting").Ping()
	res, err := c.PipelineBatch(b, nil)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("greeting = %s (found=%v), visits = %d\n",
		res[1].Value, res[1].Found, res[0].Total)

	// Pool: bounded checkout for concurrent callers.
	pool, err := beat.NewPool(beat.PoolOptions{
		Addr: addr, Size: 4,
		Options: beat.Options{Timeout: 5 * time.Second},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	err = pool.Do(ctx, func(pc *beat.Client) error {
		total, err := pc.Incr("visits")
		fmt.Printf("visits via pool = %d\n", total)
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
}
