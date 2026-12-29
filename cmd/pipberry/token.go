package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/server"
)

type tokenInfo struct {
	Name   string            `json:"name"`
	Allow  []server.Scope    `json:"allow"`
	Limits map[string]string `json:"limits,omitempty"`
	Token  string            `json:"token"`
	Line   string            `json:"line"`
}

func (c *cli) tokenCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "token",
		Short: "Make tokens for the API",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry token new <name> --allow produce,consume,admin,metrics")
		},
	}
	var allow []string
	limits := map[string]*string{"topics": new(string), "open": new(string), "calls": new(string), "write": new(string), "read": new(string)}
	create := &cobra.Command{
		Use:   "new <name>",
		Short: "Make a token and the line that lets it in",
		Long: `Print a new token to standard error, and to standard output the line for
server.tokens_file that lets it in:

  pipberry token new orders-app --allow produce >> tokens

The line has a hash, so the file gives no token away. Nothing else keeps the
token: write it down now. Agents see the new line within a second, and
deleting it takes the token back as fast.

  produce  append records
  consume  read records, and read and commit the offsets of consumer groups
  admin    create and alter topics, and move partitions between agents
  metrics  read /metrics

All but metrics may also list and describe topics, partitions and agents.

Limits keep it to some topics, and to so much a second or a day, on each agent:

  pipberry token new ada --allow produce,consume \
    --topics 'ada.*,shared' --open 16 --calls 20/s --write 1MiB/s,1GiB/day --read 4MiB/s

A call over the limit of a second waits for its turn, for up to a second. After
that, or once a day's share is used up, it is told when to come back. Days begin
at midnight UTC.`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(_ *cobra.Command, a []string) error {
			scopes := make([]server.Scope, len(allow))
			for i, s := range allow {
				scopes[i] = server.Scope(s)
			}
			var fields []string
			for _, name := range slices.Sorted(maps.Keys(limits)) {
				if value := *limits[name]; value != "" {
					fields = append(fields, name+"="+value)
				}
			}
			token, grant, err := server.NewToken(a[0], scopes, fields...)
			if err != nil {
				return usagef("cannot make the token: %v", err)
			}
			if c.json {
				info := tokenInfo{Name: grant.Name, Allow: grant.Scopes, Token: token, Line: grant.String(), Limits: map[string]string{}}
				for _, f := range grant.Limits.Fields() {
					name, value, _ := strings.Cut(f, "=")
					info.Limits[name] = value
				}
				return c.printJSON(info)
			}
			fmt.Fprintln(c.stderr, token)
			fmt.Fprintln(c.stdout, grant)
			return nil
		},
	}
	create.Flags().StringSliceVar(&allow, "allow", nil, "what it is good for: produce, consume, admin, metrics (comma separated)")
	create.Flags().StringVar(limits["topics"], "topics", "", "topics it reaches, or beginnings of their names with a * (default all)")
	create.Flags().StringVar(limits["open"], "open", "", "calls it may have open at the same time, such as 16")
	create.Flags().StringVar(limits["calls"], "calls", "", "calls it may make, such as 20/s or 20/s,10000/day")
	create.Flags().StringVar(limits["write"], "write", "", "bytes it may write, such as 1MiB/s,1GiB/day")
	create.Flags().StringVar(limits["read"], "read", "", "bytes it may read, such as 4MiB/s")
	root.AddCommand(create)
	return root
}
