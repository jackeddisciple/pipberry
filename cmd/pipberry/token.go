package main

import (
	"fmt"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/server"
)

type tokenInfo struct {
	Name  string         `json:"name"`
	Allow []server.Scope `json:"allow"`
	Token string         `json:"token"`
	Line  string         `json:"line"`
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

All but metrics may also list and describe topics, partitions and agents.`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(_ *cobra.Command, a []string) error {
			scopes := make([]server.Scope, len(allow))
			for i, s := range allow {
				scopes[i] = server.Scope(s)
			}
			token, grant, err := server.NewToken(a[0], scopes)
			if err != nil {
				return usagef("--allow and the name: %v", err)
			}
			if c.json {
				return c.printJSON(tokenInfo{Name: grant.Name, Allow: grant.Scopes, Token: token, Line: grant.String()})
			}
			fmt.Fprintln(c.stderr, token)
			fmt.Fprintln(c.stdout, grant)
			return nil
		},
	}
	create.Flags().StringSliceVar(&allow, "allow", nil, "what it is good for: produce, consume, admin, metrics (comma separated)")
	root.AddCommand(create)
	return root
}
