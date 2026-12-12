// Command produce sends a few orders through the Go SDK.
//
//	pipberry dev &
//	pipberry topic create orders --partitions 4
//	go run ./examples/go/produce
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

func main() {
	ctx := context.Background()
	addr := os.Getenv("PIPBERRY_SERVER")
	if addr == "" {
		addr = "http://localhost:9090"
	}
	client, err := pipberry.Dial(ctx, addr, pipberry.WithToken(os.Getenv("PIPBERRY_TOKEN")))
	if err != nil {
		log.Fatal(err)
	}
	p := client.Producer("orders", pipberry.ProducerOptions{MaxBatchDelay: 20 * time.Millisecond})
	var results []*pipberry.Result
	for i := range 10 {
		key := fmt.Sprintf("order-%d", 100+i)
		results = append(results, p.Send(ctx, pipberry.Record{Key: []byte(key), Value: fmt.Appendf(nil, `{"id":%d}`, 100+i)}))
	}
	for _, r := range results {
		off, err := r.Wait(ctx) // retried with the same sequence until the outcome is known
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("partition %d offset %d\n", r.Partition(), off)
	}
	if err := p.Close(ctx); err != nil {
		log.Fatal(err)
	}
}
