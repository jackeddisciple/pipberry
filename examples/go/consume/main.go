// Command consume prints one partition of orders from the beginning.
//
//	go run ./examples/go/consume -partition 0
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"

	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

func main() {
	partition := flag.Uint("partition", 0, "partition to read")
	follow := flag.Bool("follow", false, "keep waiting for new records")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := consume(ctx, uint32(*partition), *follow)
	stop()
	if err != nil {
		log.Fatal(err)
	}
}

func consume(ctx context.Context, partition uint32, follow bool) error {
	addr := os.Getenv("PIPBERRY_SERVER")
	if addr == "" {
		addr = "http://localhost:9090"
	}
	client, err := pipberry.Dial(ctx, addr, pipberry.WithToken(os.Getenv("PIPBERRY_TOKEN")))
	if err != nil {
		return err
	}
	opts := []pipberry.ConsumerOption{pipberry.FromBeginning(), pipberry.Fresh()}
	if !follow {
		opts = append(opts, pipberry.StopAtEnd())
	}
	c := client.Consumer("orders", partition, opts...)
	for c.Next(ctx) {
		r := c.Record()
		fmt.Printf("%d\t%s\t%s\n", r.Offset, r.Key, r.Value) // handle idempotently by offset
	}
	if ctx.Err() != nil {
		return nil
	}
	return c.Err()
}
