package pipberry_test

import (
	"context"
	"fmt"
	"log"
	"time"

	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

func Example() {
	ctx := context.Background()
	client, err := pipberry.Dial(ctx, "http://localhost:9090")
	if err != nil {
		log.Fatal(err)
	}

	p := client.Producer("orders", pipberry.ProducerOptions{MaxBatchDelay: 20 * time.Millisecond})
	res := p.Send(ctx, pipberry.Record{Key: []byte("order-42"), Value: []byte(`{"qty":1}`)})
	off, err := res.Wait(ctx) // retries NOT_OWNER and UNKNOWN_RESULT with the same sequence
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("committed at offset", off)

	c := client.Consumer("orders", res.Partition(), pipberry.FromOffset(0), pipberry.Fresh(), pipberry.StopAtEnd())
	for c.Next(ctx) {
		r := c.Record()
		fmt.Println(r.Offset, string(r.Value)) // make handling idempotent by offset
	}
	if err := c.Err(); err != nil {
		log.Fatal(err)
	}
}
