package main

import (
	"cmp"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/deploy/policies"
	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/roles"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/profiles"
)

// roleCmds are about who may do what in the bucket of a config.
func (c *cli) roleCmds() []*cobra.Command {
	var path, collector string
	var ttl time.Duration
	var allowSpend bool
	load := func() (config.Config, *store.Profile, string, error) {
		cfg, err := config.Load(path, c.environ)
		if err != nil {
			return cfg, nil, "", usageError{err}
		}
		if cfg.Storage.Provider == "memory" {
			return cfg, nil, "", usagef("an in-memory store has no roles; use an s3 config")
		}
		prof, err := profiles.Load(cfg.Storage.Profile)
		if err != nil {
			return cfg, nil, "", usageError{err}
		}
		return cfg, prof, cmp.Or(cfg.Storage.Endpoint, prof.Endpoint), nil
	}
	policy := &cobra.Command{
		Use:   "policy <agent|collector|verifier|lab|bucket>",
		Short: "Print the policy that gives a role what it needs and no more",
		Long: `Print the policy for a role on MinIO or AWS S3, with the bucket and prefix of
the config filled in. On AWS, bucket is the policy of the bucket itself, which
holds whatever other policies allow. Cloudflare R2 has no policies: see
pipberry storage credentials.`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(_ *cobra.Command, a []string) error {
			cfg, prof, _, err := load()
			if err != nil {
				return err
			}
			out, err := policies.For(prof.Provider, a[0], cfg.Storage.Bucket, cfg.Storage.Prefix, collector)
			if err != nil {
				return usageError{err}
			}
			fmt.Fprint(c.stdout, out)
			return nil
		},
	}
	policy.Flags().StringVar(&collector, "collector", "", "ARN of the collector, the only one the policy of a bucket lets delete")
	credentials := &cobra.Command{
		Use:   "credentials <agent|collector|verifier>",
		Short: "Sign temporary Cloudflare R2 credentials for a role",
		Long: `Sign credentials that can do what a role needs below the prefix of the config
and nothing else. They are signed here, with PIPBERRY_S3_ACCESS_KEY and
PIPBERRY_S3_SECRET_KEY of an R2 API token that may read and write the bucket.
That token stays where you run this. The output is what AWS tools take from a
credential_process.`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(_ *cobra.Command, a []string) error {
			cfg, _, endpoint, err := load()
			if err != nil {
				return err
			}
			got, err := roles.SignR2(a[0], c.getenv("PIPBERRY_S3_ACCESS_KEY", ""), c.getenv("PIPBERRY_S3_SECRET_KEY", ""), endpoint, cfg.Storage.Bucket, cfg.Storage.Prefix, time.Now(), ttl)
			if err != nil {
				return usageError{err}
			}
			return c.printJSON(got)
		},
	}
	credentials.Flags().DurationVar(&ttl, "ttl", 24*time.Hour, "how long they are good for, a week at most")
	rights := &cobra.Command{
		Use:   "rights <agent|collector|verifier>",
		Short: "Try what a role must not be able to do, with the credentials at hand",
		Long: `Send requests that a role must not get through with, and show which ones the
store refuses. Nothing is written or deleted even if it lets them through, so
this is safe on a bucket in use. The credentials are those agents would take,
and for the collector those of pipberry gc run.

Exit status is 1 if the credentials are good for more than the profile of the
provider says they have to be.`,
		Args: args(cobra.ExactArgs(1)),
		RunE: func(cmd *cobra.Command, a []string) error {
			needs := roles.Requests(a[0])
			if needs == (store.Usage{}) {
				return usagef("%q is no agent, collector or verifier", a[0])
			}
			cfg, prof, _, err := load()
			if err != nil {
				return err
			}
			if prof.Documented.IfMatch != store.ClaimYes {
				return usagef("nothing says that %s heeds If-Match, and without it this would write", prof.Provider)
			}
			if a[0] == policies.Collector {
				if err := c.collectorKeys(); err != nil {
					return err
				}
			}
			prefix := strings.Trim(cfg.Storage.Prefix, "/")
			cfg.Storage.Prefix = ""
			b, err := c.openStore(cmd.Context(), cfg, access{allowSpend: allowSpend, needs: budget.SpentOf(needs), about: "the check"})
			if err != nil {
				return err
			}
			defer b.close()
			whole, ok := b.store.(*s3.Store)
			if !ok {
				return usagef("%T has no roles", b.store)
			}
			var nonce [8]byte
			_, _ = rand.Read(nonce[:])
			var bucket, cluster store.Store = nil, whole
			if prefix != "" {
				bucket, cluster = whole, whole.Below(prefix)
			}
			found, err := roles.Check(cmd.Context(), a[0], "rights-"+hex.EncodeToString(nonce[:]), bucket, cluster)
			if err != nil {
				return err
			}
			return c.showRights(a[0], prof, found)
		},
	}
	rights.Flags().BoolVar(&allowSpend, "allow-spend", false, "allow requests to a non-local endpoint, which the provider may bill")
	out := []*cobra.Command{policy, credentials, rights}
	for _, cmd := range out {
		cmd.Flags().StringVar(&path, "config", "", "take the bucket, prefix, endpoint and profile from this pipberry.yaml")
	}
	return out
}

type ruleLine struct {
	Rule string `json:"rule"`
	// Held is by the store. Profile is what the provider's profile says.
	Held    bool   `json:"held"`
	Profile string `json:"profile"`
	Through string `json:"through,omitempty"`
}

func (c *cli) showRights(role string, prof *store.Profile, found []roles.Finding) error {
	lines, tooMuch := make([]ruleLine, len(found)), 0
	for i, f := range found {
		claim := f.Claim(prof.Enforced)
		lines[i] = ruleLine{Rule: f.Says, Held: f.Held, Profile: claim.String(), Through: f.Through}
		if !f.Held && claim == store.ClaimYes {
			tooMuch++
		}
	}
	if c.json {
		if err := c.printJSON(map[string]any{"role": role, "provider": prof.Provider, "ok": tooMuch == 0, "rules": lines}); err != nil {
			return err
		}
	} else {
		w := c.table()
		for _, l := range lines {
			by := "the store holds it to that"
			switch {
			case !l.Held && l.Profile == store.ClaimYes.String():
				by = "NOT with these credentials: " + l.Through + " got through"
			case !l.Held:
				by = "only Pipberry's own code does, " + l.Through + " got through"
			}
			fmt.Fprintf(w, "%s %s\t%s\n", role, l.Rule, by)
		}
		if err := w.Flush(); err != nil {
			return err
		}
	}
	if tooMuch > 0 {
		return exitError{code: 1, msg: fmt.Sprintf("pipberry storage rights: these credentials are good for more than the role of %s needs", role)}
	}
	return nil
}
