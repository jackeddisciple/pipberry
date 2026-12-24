package main

import (
	"errors"
	"fmt"
	"slices"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/profiles"
)

func (c *cli) ledger() (*budget.Ledger, error) {
	if p := c.getenv("PIPBERRY_BUDGET_FILE", ""); p != "" {
		return budget.Open(p), nil
	}
	p, err := budget.DefaultPath()
	if err != nil {
		return nil, err
	}
	return budget.Open(p), nil
}

func (c *cli) budgetCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "budget",
		Short: "Show and set what may be sent to a paid store this month",
		Long: `Requests to a store that is not local are written down before they are sent,
in ~/.pipberry/budget.json or $PIPBERRY_BUDGET_FILE. A run that does not fit
what is left of the month refuses to start. The month's limit is the free tier
in the provider's profile, unless budget set says otherwise. What other
programs send to the same account is not in the ledger: add it by hand.`,
		Args: noArgs,
		RunE: func(*cobra.Command, []string) error { return usagef("Usage: pipberry budget show|set|reset") },
	}
	root.AddCommand(c.budgetShowCmd(), c.budgetSetCmd(), c.budgetResetCmd())
	return root
}

type budgetBucket struct {
	Bucket string `json:"bucket"`
	budget.Spent
}

type budgetProvider struct {
	Provider string         `json:"provider"`
	Buckets  []budgetBucket `json:"buckets"`
	Used     budget.Spent   `json:"used"`
	Limit    *budget.Spent  `json:"limit,omitempty"`
	// LimitFrom is free tier or budget set.
	LimitFrom string        `json:"limit_from,omitempty"`
	Left      *budget.Spent `json:"left,omitempty"`
	CostUSD   *float64      `json:"cost_usd,omitempty"`
}

// budgetOfMonth says what each provider was sent and may be sent, those with
// a limit even if they were sent nothing.
func budgetOfMonth(b *budget.Book, month, only string) ([]budgetProvider, error) {
	named := map[string]*store.Profile{}
	for _, n := range profiles.Names() {
		p, err := profiles.Load(n)
		if err != nil {
			return nil, err
		}
		if b.Limit(p) != nil {
			named[n] = p
		}
	}
	for n := range b.Months[month] {
		if named[n] == nil {
			p, err := profiles.Load(n)
			if err != nil {
				p = &store.Profile{Provider: n}
			}
			named[n] = p
		}
	}
	var out []budgetProvider
	for _, name := range core.SortedKeys(named) {
		if only != "" && name != only {
			continue
		}
		p := named[name]
		row := budgetProvider{Provider: name, Buckets: []budgetBucket{}, Used: b.Total(month, name), Limit: b.Limit(p)}
		for _, bucket := range core.SortedKeys(b.Months[month][name]) {
			row.Buckets = append(row.Buckets, budgetBucket{bucket, b.Of(month, budget.Key{Provider: name, Bucket: bucket})})
		}
		if row.Limit != nil {
			left := row.Limit.Minus(row.Used)
			row.Left, row.LimitFrom = &left, "free tier"
			if _, set := b.Limits[name]; set {
				row.LimitFrom = "budget set"
			}
		}
		if usd, ok := p.CostUSD(row.Used.ClassA, row.Used.ClassB); ok {
			row.CostUSD = &usd
		}
		out = append(out, row)
	}
	return out, nil
}

func (c *cli) budgetShowCmd() *cobra.Command {
	var provider string
	cmd := &cobra.Command{
		Use:   "show",
		Short: "Show what was sent this month and what is left",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			l, err := c.ledger()
			if err != nil {
				return err
			}
			book, err := l.Read()
			if err != nil {
				return err
			}
			rows, err := budgetOfMonth(book, l.Month(), provider)
			if err != nil {
				return err
			}
			if c.json {
				return c.printJSON(struct {
					Ledger    string           `json:"ledger"`
					Month     string           `json:"month"`
					Providers []budgetProvider `json:"providers"`
				}{l.Path(), l.Month(), rows})
			}
			fmt.Fprintf(c.stdout, "month       %s in UTC, from %s\n\n%-15s %-20s %12s %12s\n", l.Month(), l.Path(), "provider", "bucket", "class A", "class B")
			for _, r := range rows {
				line := func(what string, s budget.Spent, note string) {
					if note != "" {
						note = "  " + note
					}
					fmt.Fprintf(c.stdout, "%-15s %-20s %12s %12s%s\n", r.Provider, what, thousands(float64(s.ClassA)), thousands(float64(s.ClassB)), note)
				}
				for _, b := range r.Buckets {
					line(b.Bucket, b.Spent, "")
				}
				soFar := ""
				if r.CostUSD != nil {
					soFar = "$" + budget.Dollars(*r.CostUSD) + " so far"
				}
				if r.Limit == nil {
					line("(total)", r.Used, soFar)
					continue
				}
				line("(total)", r.Used, "")
				line("(limit)", *r.Limit, r.LimitFrom)
				line("(left)", *r.Left, soFar)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&provider, "provider", "", "only this provider")
	return cmd
}

func (c *cli) budgetSetCmd() *cobra.Command {
	var provider, bucket string
	var limit, used budget.Spent
	var fromProfile bool
	cmd := &cobra.Command{
		Use:   "set",
		Short: "Set a provider's monthly limit, or what a bucket was sent this month",
		Long: `Set how many requests a provider may be sent in a month, over all buckets, or
correct what the ledger says a bucket was sent. A limit above the free tier
costs money, and a run still needs budget.max_spend_usd to use it.`,
		Args: noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			set := cmd.Flags().Changed
			limits, uses := set("class-a") || set("class-b"), set("used-class-a") || set("used-class-b")
			switch {
			case provider == "":
				return usagef("--provider is required")
			case !limits && !uses && !fromProfile:
				return usagef("nothing to set: pass --class-a, --class-b, --from-profile, --used-class-a or --used-class-b")
			case limits && fromProfile:
				return usagef("--from-profile takes the limits back that --class-a and --class-b set")
			case uses && bucket == "":
				return usagef("--used-class-a and --used-class-b need --bucket")
			}
			p, err := profiles.Load(provider)
			if err != nil {
				return usageError{err}
			}
			l, err := c.ledger()
			if err != nil {
				return err
			}
			return l.Update(func(b *budget.Book) error {
				if fromProfile {
					b.SetLimit(p.Provider, nil)
				}
				if limits {
					next := b.Limit(p)
					if next == nil {
						next = &budget.Spent{}
					}
					if set("class-a") {
						next.ClassA = limit.ClassA
					}
					if set("class-b") {
						next.ClassB = limit.ClassB
					}
					b.SetLimit(p.Provider, next)
				}
				if uses {
					k := budget.Key{Provider: p.Provider, Bucket: bucket}
					next := b.Of(l.Month(), k)
					if set("used-class-a") {
						next.ClassA = used.ClassA
					}
					if set("used-class-b") {
						next.ClassB = used.ClassB
					}
					b.Set(l.Month(), k, next)
				}
				return nil
			})
		},
	}
	f := cmd.Flags()
	f.StringVar(&provider, "provider", "", "profile of the provider")
	f.Uint64Var(&limit.ClassA, "class-a", 0, "most PUT and LIST requests a month, over all buckets")
	f.Uint64Var(&limit.ClassB, "class-b", 0, "most GET and HEAD requests a month, over all buckets")
	f.BoolVar(&fromProfile, "from-profile", false, "go back to the free tier in the profile")
	f.StringVar(&bucket, "bucket", "", "bucket that --used-class-a and --used-class-b are about")
	f.Uint64Var(&used.ClassA, "used-class-a", 0, "PUT and LIST requests the bucket was sent this month")
	f.Uint64Var(&used.ClassB, "used-class-b", 0, "GET and HEAD requests the bucket was sent this month")
	return cmd
}

func (c *cli) budgetResetCmd() *cobra.Command {
	var provider, bucket string
	var all bool
	cmd := &cobra.Command{
		Use:   "reset",
		Short: "Forget what was sent this month",
		Long: `Forget what a provider or one of its buckets was sent this month. The provider
does not: reset only what the ledger has wrong. --all starts the ledger over,
limits and earlier months included.`,
		Args: noArgs,
		RunE: func(*cobra.Command, []string) error {
			l, err := c.ledger()
			if err != nil {
				return err
			}
			switch {
			case all && (provider != "" || bucket != ""):
				return usagef("--all cannot be combined with --provider or --bucket")
			case all:
				if err := l.Reset(); err != nil {
					return err
				}
				fmt.Fprintf(c.stdout, "started %s over\n", l.Path())
				return nil
			case provider == "":
				return usagef("name a --provider, or pass --all")
			}
			var gone budget.Spent
			err = l.Update(func(b *budget.Book) error {
				month := b.Months[l.Month()][provider]
				if bucket == "" {
					gone = b.Total(l.Month(), provider)
					clear(month)
					return nil
				}
				if !slices.Contains(core.SortedKeys(month), bucket) {
					return errors.New("the ledger has nothing on " + provider + "/" + bucket + " this month")
				}
				gone = month[bucket]
				delete(month, bucket)
				return nil
			})
			if err != nil {
				return err
			}
			what := provider
			if bucket != "" {
				what += "/" + bucket
			}
			fmt.Fprintf(c.stdout, "forgot %s class A and %s class B requests to %s in %s\n", thousands(float64(gone.ClassA)), thousands(float64(gone.ClassB)), what, l.Month())
			return nil
		},
	}
	f := cmd.Flags()
	f.StringVar(&provider, "provider", "", "provider to forget")
	f.StringVar(&bucket, "bucket", "", "only this bucket")
	f.BoolVar(&all, "all", false, "start the whole ledger over, also when it cannot be read")
	return cmd
}
