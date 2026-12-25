package main

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/bench"
	"github.com/jackeddisciple/pipberry/internal/bench/cost"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/profiles"
)

func (c *cli) benchCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "bench",
		Short: "Predict and measure what a workload costs",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry bench cost|run|report|soak")
		},
	}
	cmd.AddCommand(c.benchCostCmd(), c.benchRunCmd(), c.benchReportCmd(), c.benchSoakCmd())
	return cmd
}

type costFlags struct {
	config, layout                            string
	agents, partitions, idle, cgSize, readers int
	flush, retention                          time.Duration
	rate                                      config.Size
	appends                                   float64
	providers                                 []string
	table, kafka                              bool
}

func (c *cli) benchCostCmd() *cobra.Command {
	f := costFlags{agents: 1, partitions: 1, cgSize: 1, retention: 7 * 24 * time.Hour, layout: string(cost.Separate)}
	cmd := &cobra.Command{
		Use:   "cost",
		Short: "Predict the requests of a workload and what they cost a month",
		Long: `Work out the requests a workload sends and what a month of them costs, from
the cost model and the list prices in the provider profiles. Nothing is sent.
Unless --appends says otherwise it assumes the worst: every busy partition has
records in every flush.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error { return c.benchCost(cmd, f) },
	}
	flags := cmd.Flags()
	flags.StringVar(&f.config, "config", "", "take the flush interval, heartbeats and the other knobs from this pipberry.yaml")
	flags.IntVar(&f.agents, "agents", f.agents, "running agents")
	flags.IntVar(&f.partitions, "partitions", f.partitions, "partitions with records in every flush, over all agents")
	flags.IntVar(&f.idle, "idle", 0, "partitions without traffic")
	flags.IntVar(&f.cgSize, "cg-size", f.cgSize, "partitions in a commit group")
	flags.DurationVar(&f.flush, "flush", 0, "flush interval (default write.max_batch_delay, 250ms)")
	flags.Float64Var(&f.appends, "appends", 0, "appends a second over all partitions, if there are too few for every flush")
	flags.StringVar(&f.layout, "layout", f.layout, "separate segments for each group, one shared segment per agent, or inline records")
	flags.TextVar(&f.rate, "rate", config.Size(0), "bytes appended a second, such as 10MiB")
	flags.DurationVar(&f.retention, "retention", f.retention, "how long records are kept")
	flags.IntVar(&f.readers, "readers", 0, "agents that read each group as it is written")
	flags.StringSliceVar(&f.providers, "provider", nil, "profiles to price it with (default all that have prices)")
	flags.BoolVar(&f.table, "table", false, "compare flush intervals and group sizes, by what flushes alone cost")
	flags.BoolVar(&f.kafka, "kafka", false, "add the machines, disks and network on AWS, next to what Kafka needs for the same data")
	return cmd
}

func (c *cli) benchCost(cmd *cobra.Command, f costFlags) error {
	cfg, err := config.Load(f.config, c.environ)
	if err != nil {
		return usageError{err}
	}
	switch {
	case f.cgSize < 1:
		return usagef("--cg-size must be at least 1")
	case f.partitions < 0 || f.idle < 0:
		return usagef("--partitions and --idle cannot be negative")
	case !cmd.Flags().Changed("flush"):
		f.flush = cfg.Write.MaxBatchDelay.D()
	}
	priced, err := pricedProfiles(f.providers)
	if err != nil {
		return usageError{err}
	}
	load := bench.Upkeep(cfg)
	load.Agents, load.Groups, load.Partitions, load.Idle = f.agents, groupsOf(f.partitions, f.cgSize), f.partitions, groupsOf(f.idle, f.cgSize)
	load.Flush, load.Layout, load.Readers = f.flush, cost.Layout(f.layout), f.readers
	load.BytesPerSecond, load.Appends, load.Retention = float64(f.rate), f.appends, f.retention
	if err := load.Validate(); err != nil {
		return usageError{err}
	}
	if f.table {
		return c.costTable(load, f, priced)
	}

	type priceRow struct {
		Provider string `json:"provider"`
		cost.Bill
		PerGiBUSD float64 `json:"per_gib_usd,omitempty"`
	}
	var rows []priceRow
	for _, p := range priced {
		b, _ := load.Bill(p)
		perGiB, _ := load.PerGiB().CostUSD(p)
		rows = append(rows, priceRow{p.Provider, b, perGiB})
	}
	type runningRow struct {
		System string `json:"system"`
		cost.Running
	}
	var next []runningRow
	if f.kafka {
		s3, err := profiles.Load("aws-s3")
		if err != nil {
			return err
		}
		ours, _ := load.Running(s3, cost.AWS)
		next = []runningRow{{"pipberry on aws-s3", ours}, {"Kafka", load.Kafka(cost.AWS)}}
	}
	r := load.Rates()
	if c.json {
		return c.printJSON(struct {
			Agents    int          `json:"agents"`
			Groups    int          `json:"groups"`
			Idle      int          `json:"idle_groups"`
			Flush     string       `json:"flush"`
			Layout    cost.Layout  `json:"layout"`
			PutPerS   float64      `json:"put_per_second"`
			ListPerS  float64      `json:"list_per_second"`
			GetPerS   float64      `json:"get_per_second"`
			Month     store.Usage  `json:"month"`
			Providers []priceRow   `json:"providers"`
			Kafka     []runningRow `json:"next_to_kafka,omitempty"`
		}{load.Agents, load.Groups, load.Idle, load.Flush.String(), load.Layout, r.Put, r.List, r.Get, load.Over(cost.Month), rows, next})
	}
	fmt.Fprintf(c.stdout, "workload    %s, %s in %s, a flush every %v, %s\n", count(f.agents, "agent"), count(f.partitions, "busy partition"), count(load.Groups, "group"), load.Flush, layoutName(load.Layout))
	fmt.Fprintf(c.stdout, "a second    %s PUT, %s LIST, %s GET\n", figure(r.Put), figure(r.List), figure(r.Get))
	month := load.Over(cost.Month)
	fmt.Fprintf(c.stdout, "a month     %s class A and %s class B requests, %s GB stored\n\n", thousands(float64(month.ByClass(store.ClassA))), thousands(float64(month.ByClass(store.ClassB))), figure(rows[0].StoredGB))
	fmt.Fprintf(c.stdout, "%-15s %12s %12s %12s %12s\n", "a month on", "requests", "storage", "total", "per GiB")
	for _, row := range rows {
		perGiB := "-"
		if row.PerGiBUSD > 0 {
			perGiB = fmt.Sprintf("$%.4f", row.PerGiBUSD)
		}
		fmt.Fprintf(c.stdout, "%-15s %12s %12s %12s %12s\n", row.Provider, usd(row.RequestsUSD), usd(row.StorageUSD), usd(row.TotalUSD), perGiB)
	}
	if f.kafka {
		fmt.Fprintf(c.stdout, "\n%-19s %11s %11s %11s %11s %11s\n", "a month in 3 zones", cost.AWS.Name, "storage", "network", "requests", "total")
	}
	for _, row := range next {
		fmt.Fprintf(c.stdout, "%-19s %11s %11s %11s %11s %11s\n", row.System, usd(row.MachinesUSD), usd(row.StorageUSD), usd(row.ZonesUSD), usd(row.RequestsUSD), usd(row.TotalUSD))
	}
	return nil
}

// costTable leaves out what does not depend on flushes.
func (c *cli) costTable(load cost.Load, f costFlags, priced []*store.Profile) error {
	type cell struct {
		Provider string  `json:"provider"`
		Flush    string  `json:"flush"`
		CGSize   int     `json:"cg_size"`
		Groups   int     `json:"groups"`
		USD      float64 `json:"month_usd"`
	}
	flushes := []time.Duration{25 * time.Millisecond, 50 * time.Millisecond, 100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond, time.Second}
	var sizes []int
	for size := 1; size < 4*max(f.partitions, 1); size *= 4 {
		if n := min(size, max(f.partitions, 1)); len(sizes) == 0 || sizes[len(sizes)-1] != n {
			sizes = append(sizes, n)
		}
	}
	var cells []cell
	for i, p := range priced {
		if !c.json {
			if i > 0 {
				fmt.Fprintln(c.stdout)
			}
			fmt.Fprintf(c.stdout, "a month of commits and %s on %s, %s of %s\n\n%-9s", layoutName(load.Layout), p.Provider, count(f.partitions, "busy partition"), map[bool]string{true: "one agent", false: count(f.agents, "agent")}[f.agents == 1], "flush")
			for _, size := range sizes {
				fmt.Fprintf(c.stdout, " %10s", count(groupsOf(f.partitions, size), "group"))
			}
			fmt.Fprintln(c.stdout)
		}
		for _, flush := range flushes {
			if !c.json {
				fmt.Fprintf(c.stdout, "%-9v", flush)
			}
			for _, size := range sizes {
				l := cost.Load{Agents: load.Agents, Groups: groupsOf(f.partitions, size), Flush: flush, Appends: load.Appends, Layout: load.Layout}
				v, _ := l.Rates().CostUSD(p)
				v *= cost.Month.Seconds()
				cells = append(cells, cell{p.Provider, flush.String(), size, l.Groups, v})
				if !c.json {
					fmt.Fprintf(c.stdout, " %10s", "$"+thousands(v))
				}
			}
			if !c.json {
				fmt.Fprintln(c.stdout)
			}
		}
	}
	if c.json {
		return c.printJSON(cells)
	}
	return nil
}

func groupsOf(partitions, size int) int { return (partitions + size - 1) / size }

func pricedProfiles(names []string) ([]*store.Profile, error) {
	var out []*store.Profile
	all := len(names) == 0
	if all {
		names = profiles.Names()
	}
	for _, n := range names {
		p, err := profiles.Load(n)
		if err != nil {
			return nil, err
		}
		if p.Prices == nil {
			if all {
				continue
			}
			return nil, fmt.Errorf("the profile of %s has no prices", p.Provider)
		}
		out = append(out, p)
	}
	return out, nil
}

func layoutName(l cost.Layout) string {
	if l == cost.Inline {
		return "inline records"
	}
	return string(l) + " segments"
}

func count(n int, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return strconv.Itoa(n) + " " + what + "s"
}

// figure keeps what a reader can use of a rate.
func figure(v float64) string {
	switch {
	case v >= 100:
		return thousands(v)
	case v >= 10:
		return strconv.FormatFloat(math.Round(v*10)/10, 'f', -1, 64)
	default:
		return strconv.FormatFloat(math.Round(v*1000)/1000, 'f', -1, 64)
	}
}

func usd(v float64) string {
	if v >= 1000 {
		return "$" + thousands(v)
	}
	return fmt.Sprintf("$%.2f", v)
}

func thousands(v float64) string {
	s := strconv.FormatFloat(math.Round(v), 'f', 0, 64)
	var b strings.Builder
	for i, d := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(d)
	}
	return b.String()
}
