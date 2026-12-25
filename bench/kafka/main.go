// Command kafka puts the appends of pipberry's benchmark plans on a Kafka
// cluster, for B-13. It is a module of its own to keep the client library
// out of the engine.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/jackeddisciple/pipberry/internal/bench"
	"github.com/jackeddisciple/pipberry/internal/config"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "kafka:", err)
		os.Exit(1)
	}
}

// Every topic has three copies, and an append is acknowledged once two of
// them have it, as pipberry's is once the store does.
const copies = 3

var topicConfig = map[string]string{"min.insync.replicas": "2", "compression.type": "producer"}

func run(ctx context.Context, args []string) error {
	var cut bench.Cut
	f := flag.NewFlagSet("kafka", flag.ContinueOnError)
	brokers := f.String("brokers", "kafka1:9092,kafka2:9092,kafka3:9092", "where the brokers listen")
	out := f.String("out", "bench/results", "write a file for each plan into this directory")
	engine := f.String("engine", "Kafka", "what the brokers run")
	where := f.String("where", "", "what else is known about them")
	f.StringVar(&cut.Only, "only", "", "measure only the points whose name contains this")
	f.IntVar(&cut.Runs, "runs", 0, "measure each point so often")
	f.DurationVar(&cut.Warmup, "warmup", 0, "run so long before anything counts")
	f.DurationVar(&cut.Measure, "measure", 0, "measure so long")
	if err := f.Parse(args); err != nil {
		return err
	}
	c, err := dial(strings.Split(*brokers, ","))
	if err != nil {
		return err
	}
	defer c.admin.Close()
	if err := c.ready(ctx); err != nil {
		return err
	}
	env := bench.Here(*engine)
	env.Store, env.Where = fmt.Sprintf("%d brokers", copies), *where
	if env.RoundTrip, err = c.roundTrip(ctx); err != nil {
		return err
	}
	for _, path := range f.Args() {
		p, err := bench.ReadPlan(path, cut)
		if err != nil {
			return err
		}
		if err := c.measure(ctx, p, env, filepath.Join(*out, p.Name+"-kafka.json")); err != nil {
			return err
		}
	}
	return nil
}

func (c *cluster) measure(ctx context.Context, p *bench.Plan, env bench.Environment, file string) error {
	res, err := bench.Start(p, env, topicConfig, nil)
	if err != nil {
		return err
	}
	if err := p.Each(func(i, n int, at *bench.Point) error {
		if at.Do != bench.Append {
			return errors.New("only appends are compared")
		}
		log, err := c.topic(ctx, fmt.Sprintf("bench-%d-%d-%d", time.Now().UnixMilli(), i+1, n+1), at.Partitions)
		if err != nil {
			return err
		}
		run, err := bench.Drive(ctx, p, i, log)
		if err := errors.Join(err, c.drop(log)); err != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "%s %s, run %d of %d: %s\n", p.ID, at.Name, n+1, p.Runs, run)
		res.Points[i].Runs = append(res.Points[i].Runs, run)
		return res.Write(file)
	}); err != nil {
		return err
	}
	table, err := res.Table(nil)
	fmt.Printf("%s %s\n\n%s\nwrote %s\n", p.ID, p.Title, table, file)
	return err
}

type cluster struct {
	brokers []string
	client  *kgo.Client
	admin   *kadm.Client
}

func dial(brokers []string) (*cluster, error) {
	c, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, err
	}
	return &cluster{brokers, c, kadm.NewClient(c)}, nil
}

// ask gets the metadata of topics from a broker. kadm would take it from a
// cache.
func (c *cluster) ask(ctx context.Context, topics ...string) (*kmsg.MetadataResponse, error) {
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = []kmsg.MetadataRequestTopic{}
	for _, name := range topics {
		t := kmsg.NewMetadataRequestTopic()
		t.Topic = &name
		req.Topics = append(req.Topics, t)
	}
	return req.RequestWith(ctx, c.client)
}

// ready waits until the brokers have found each other.
func (c *cluster) ready(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for up := 0; ; {
		m, err := c.ask(ctx)
		if err == nil {
			up = len(m.Brokers)
		}
		if up == copies {
			return nil
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
			return fmt.Errorf("%d of %d brokers are up: %w", up, copies, cmp.Or(err, ctx.Err()))
		}
	}
}

func (c *cluster) roundTrip(ctx context.Context) (config.Duration, error) {
	var took []time.Duration
	for range 21 {
		start := time.Now()
		if _, err := c.ask(ctx); err != nil {
			return 0, err
		}
		took = append(took, time.Since(start))
	}
	slices.Sort(took)
	return config.Duration(took[len(took)/2].Round(time.Microsecond)), nil
}

func (c *cluster) topic(ctx context.Context, name string, partitions int) (topic, error) {
	settings := map[string]*string{}
	for k, v := range topicConfig {
		settings[k] = &v
	}
	t := topic{brokers: c.brokers, name: name}
	if _, err := c.admin.CreateTopic(ctx, int32(partitions), copies, settings, name); err != nil {
		return t, fmt.Errorf("create %s: %w", name, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		m, err := c.ask(ctx, name)
		if err != nil {
			return t, err
		}
		led := 0
		for _, p := range m.Topics[0].Partitions {
			if p.Leader >= 0 && len(p.ISR) == copies {
				led++
			}
		}
		if led == partitions {
			return t, nil
		}
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
			return t, fmt.Errorf("%d of %d partitions of %s are led and copied: %w", led, partitions, name, ctx.Err())
		}
	}
}

func (c *cluster) drop(t topic) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := c.admin.DeleteTopic(ctx, t.name)
	return err
}

// topic is a log like any other to the load generator.
type topic struct {
	brokers []string
	name    string
}

func (t topic) Client() bench.Client {
	c, err := kgo.NewClient(
		kgo.SeedBrokers(t.brokers...), kgo.DefaultProduceTopic(t.name), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()), kgo.ProducerLinger(0), kgo.ProducerBatchCompression(kgo.NoCompression()),
		// Else it waits for brokers that are gone for good.
		kgo.AllowIdempotentProduceCancellation(),
	)
	return client{c, err}
}

type client struct {
	c   *kgo.Client
	err error
}

func (c client) Append(ctx context.Context, partition uint32, values [][]byte) error {
	if c.err != nil {
		return c.err
	}
	records := make([]*kgo.Record, len(values))
	for i, v := range values {
		records[i] = &kgo.Record{Partition: int32(partition), Value: v}
	}
	return c.c.ProduceSync(ctx, records...).FirstErr()
}

func (c client) Close() {
	if c.err == nil {
		c.c.Close()
	}
}
