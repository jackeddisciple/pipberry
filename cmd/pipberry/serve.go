package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
	"github.com/jackeddisciple/pipberry/profiles"
)

// Local MinIO from deploy/docker-compose.yml.
const (
	devMinIO     = "http://127.0.0.1:19000"
	devAccessKey = "pipberry"
	devSecretKey = "pipberry-local-only"
)

// leaveTimeout bounds how long a stopping agent hands its groups over.
const leaveTimeout = 10 * time.Second

type serveOptions struct {
	cfg      config.Config
	store    store.Store
	storeTag string
	agent    string
	listen   string
	tokens   []string
}

func (c *cli) serverCmd() *cobra.Command {
	srv := &cobra.Command{
		Use:   "server",
		Short: "Run an agent",
		Args:  noArgs,
		RunE: func(*cobra.Command, []string) error {
			return usagef("Usage: pipberry server start --config pipberry.yaml")
		},
	}
	var path, listen string
	var allowSpend, allowUnsafe bool
	start := &cobra.Command{
		Use:   "start",
		Short: "Run an agent from a config file",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := config.Load(path, c.environ)
			if err != nil {
				return usageError{err}
			}
			if listen != "" {
				cfg.Server.Listen = listen
			}
			opts := serveOptions{cfg: cfg, agent: cfg.Server.AgentID, listen: cfg.Server.Listen}
			if opts.agent == "" {
				opts.agent = hostAgentID()
			}
			if opts.tokens, err = c.tokens(cfg.Server.TokensFile); err != nil {
				return err
			}
			if opts.store, opts.storeTag, err = c.openStore(cmd.Context(), cfg.Storage, allowSpend, allowUnsafe); err != nil {
				return err
			}
			if b, ok := budgetOf(cfg); ok {
				opts.store = store.Limit(opts.store, b)
			}
			return c.serve(cmd.Context(), opts)
		},
	}
	start.Flags().StringVar(&path, "config", "", "pipberry.yaml (defaults and PIPBERRY_* overrides if omitted)")
	start.Flags().StringVar(&listen, "listen", "", "override server.listen")
	start.Flags().BoolVar(&allowSpend, "allow-spend", false, "allow a non-local endpoint, which the provider may bill")
	start.Flags().BoolVar(&allowUnsafe, "allow-unsafe", false, "run on a provider whose profile says unsupported")
	srv.AddCommand(start)
	return srv
}

func (c *cli) devCmd() *cobra.Command {
	var listen string
	var useMinIO bool
	cmd := &cobra.Command{
		Use:   "dev",
		Short: "Run a local single-agent cluster on an in-memory store or local MinIO",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg := config.Defaults()
			cfg.Cluster = "dev"
			cfg.Write.MaxBatchDelay = config.Duration(5 * time.Millisecond)
			opts := serveOptions{cfg: cfg, agent: "dev", listen: listen, store: memory.New(memory.Config{}), storeTag: "in-memory store, gone on exit"}
			if useMinIO {
				s, tag, err := c.devMinIO(cmd.Context())
				if err != nil {
					return err
				}
				opts.store, opts.storeTag = s, tag
			}
			return c.serve(cmd.Context(), opts)
		},
	}
	cmd.Flags().StringVar(&listen, "listen", c.getenv("PIPBERRY_SERVER_LISTEN", "127.0.0.1:9090"), "address to serve on; or set PIPBERRY_SERVER_LISTEN")
	cmd.Flags().BoolVar(&useMinIO, "minio", false, "use MinIO from make minio-up instead of memory")
	return cmd
}

func (c *cli) devMinIO(ctx context.Context) (store.Store, string, error) {
	endpoint := c.getenv("PIPBERRY_S3_ENDPOINT", devMinIO)
	if !s3.Local(endpoint) {
		return nil, "", usagef("dev --minio only uses a local endpoint, not %s", endpoint)
	}
	s, err := s3.New(ctx, s3.Config{
		Endpoint: endpoint, Bucket: "pipberry-dev", Prefix: "dev", PathStyle: true,
		AccessKey: c.getenv("PIPBERRY_S3_ACCESS_KEY", devAccessKey), SecretKey: c.getenv("PIPBERRY_S3_SECRET_KEY", devSecretKey),
	})
	if err == nil {
		err = s.EnsureBucket(ctx)
	}
	if err != nil {
		return nil, "", fmt.Errorf("MinIO at %s: %w (start it with make minio-up)", endpoint, err)
	}
	return s, "MinIO at " + endpoint + ", bucket pipberry-dev under dev/", nil
}

// openStore refuses anything that could be billed unless allowSpend is set.
func (c *cli) openStore(ctx context.Context, sc config.Storage, allowSpend, allowUnsafe bool) (store.Store, string, error) {
	if sc.Provider == "memory" {
		return memory.New(memory.Config{}), "in-memory store, gone on exit", nil
	}
	prof, err := profiles.Load(sc.Profile)
	if err != nil {
		return nil, "", usageError{err}
	}
	unsafe, err := prof.Admit(allowUnsafe)
	if err != nil {
		return nil, "", fmt.Errorf("%w (pass --allow-unsafe to run anyway)", err)
	}
	if unsafe {
		fmt.Fprintf(c.stderr, "warning: %s is marked unsupported for authoritative mode\n", prof.Provider)
	}
	endpoint := sc.Endpoint
	if endpoint == "" {
		endpoint = prof.Endpoint
	}
	if !s3.Local(endpoint) && !allowSpend {
		where := endpoint
		if where == "" {
			where = "the AWS default endpoint"
		}
		return nil, "", usagef("refusing %s: requests to a non-local endpoint may be billed, pass --allow-spend", where)
	}
	s, err := s3.New(ctx, s3.Config{
		Endpoint: endpoint, Region: sc.Region, Bucket: sc.Bucket, Prefix: sc.Prefix, PathStyle: sc.PathStyle,
		RequestTimeout: sc.RequestTimeout.D(),
		AccessKey:      c.getenv("PIPBERRY_S3_ACCESS_KEY", ""), SecretKey: c.getenv("PIPBERRY_S3_SECRET_KEY", ""),
	})
	if err != nil {
		return nil, "", err
	}
	return s, fmt.Sprintf("%s bucket %s under %s/ at %s", prof.Provider, sc.Bucket, strings.Trim(sc.Prefix, "/"), endpoint), nil
}

// budgetOf caps what one run may send to a real store. A refusal is an
// ambiguous outcome the engine already handles, never a failure.
func budgetOf(cfg config.Config) (store.Budget, bool) {
	b := cfg.Budget
	if !b.Enabled || cfg.Storage.Provider == "memory" {
		return store.Budget{}, false
	}
	classB := uint64(max(b.PerRunClassB, 0))
	return store.Budget{ClassA: uint64(max(b.PerRunClassA, 0)), ClassB: classB, Reserve: classB / 100}, true
}

// tokens come from PIPBERRY_SERVER_TOKENS (comma separated) and the tokens
// file (one per line, # comments).
func (c *cli) tokens(file string) ([]string, error) {
	var out []string
	for t := range strings.SplitSeq(c.getenv("PIPBERRY_SERVER_TOKENS", ""), ",") {
		if t = strings.TrimSpace(t); t != "" {
			out = append(out, t)
		}
	}
	if file == "" {
		return out, nil
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, fmt.Errorf("server.tokens_file: %w", err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if t := strings.TrimSpace(sc.Text()); t != "" && !strings.HasPrefix(t, "#") {
			out = append(out, t)
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("server.tokens_file: %w", err)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("server.tokens_file %s holds no tokens", file)
	}
	return out, nil
}

// hostAgentID derives a stable agent ID from the host name.
func hostAgentID() string {
	h, _ := os.Hostname()
	h, _, _ = strings.Cut(h, ".")
	id := strings.Map(func(r rune) rune {
		if r < 128 && format.ValidateID(string(r)) == nil {
			return r
		}
		return '-'
	}, h)
	if format.ValidateID(id) != nil || id == "." || id == ".." {
		return "agent-1"
	}
	return id
}

// advertised is the URL other hosts reach a listener at. One on every
// address is reached by the host name.
func advertised(configured string, addr net.Addr) string {
	if configured != "" {
		return configured
	}
	tcp, ok := addr.(*net.TCPAddr)
	if !ok || !tcp.IP.IsUnspecified() {
		return "http://" + addr.String()
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "127.0.0.1"
	}
	return "http://" + net.JoinHostPort(host, strconv.Itoa(tcp.Port))
}

func agentConfig(o serveOptions, addr net.Addr, log *slog.Logger) server.AgentConfig {
	cfg := o.cfg
	var stride format.Stride
	if cfg.GC.PruneChain {
		stride = format.DefaultPruneStride
	}
	return server.AgentConfig{
		Cluster: cfg.Cluster, Agent: o.agent, Store: o.store, Version: version, Logger: log,
		Writer: writer.Config{
			MaxBatchBytes: int(cfg.Write.MaxBatchBytes), MaxBatchDelay: cfg.Write.MaxBatchDelay.D(), CommitDeadline: cfg.Storage.CommitDeadline.D(),
			IdleProbe: server.DefaultIdleProbe, MinDwell: cfg.Liveness.MinDwell.D(),
			CheckpointEvery: uint64(cfg.Checkpoint.EveryGenerations), CheckpointInterval: cfg.Checkpoint.MaxInterval.D(),
			HintEvery: server.DefaultHintEvery, HintInterval: server.DefaultHintInterval,
		},
		Reader: reader.Config{CacheBytes: int64(cfg.Read.Cache), RefreshInterval: cfg.Read.HeadRefresh.D()},
		Liveness: &liveness.Config{
			Endpoint: advertised(cfg.Server.AdvertiseURL, addr), Heartbeat: cfg.Liveness.HeartbeatInterval.D(), Listing: cfg.Liveness.ListingInterval.D(),
			Lease: cfg.Liveness.LeaseTimeout.D(), MinDwell: cfg.Liveness.MinDwell.D(),
		},
		Catalog:       topics.Config{Deadline: cfg.Storage.CommitDeadline.D(), PruneStride: stride},
		MaxGroupBytes: int64(cfg.Write.GroupBuffer), MaxAgentBytes: int64(cfg.Write.AgentBuffer),
		RetentionInterval: cfg.Retention.CheckInterval.D(),
	}
}

type serving struct {
	Agent   string `json:"agent"`
	Cluster string `json:"cluster"`
	URL     string `json:"url"`
	Store   string `json:"store"`
	Auth    bool   `json:"auth"`
}

// serve runs the agent until ctx ends. Then it hands its groups over while
// it still answers, drains HTTP and stops actors.
func (c *cli) serve(ctx context.Context, o serveOptions) error {
	log := slog.New(slog.NewTextHandler(c.stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	ln, err := net.Listen("tcp", o.listen)
	if err != nil {
		return err
	}
	a, err := server.StartAgent(ctx, agentConfig(o, ln.Addr(), log))
	if err != nil {
		ln.Close()
		return err
	}
	defer a.Close()
	srv := server.NewHTTPServer(o.listen, server.NewHandler(a, server.HTTPConfig{Tokens: o.tokens, ForwardToOwner: o.cfg.Server.ForwardToOwner}))
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()

	info := serving{Agent: a.ID(), Cluster: a.Cluster(), URL: "http://" + ln.Addr().String(), Store: o.storeTag, Auth: len(o.tokens) > 0}
	if c.json {
		_ = c.printJSON(info)
	} else {
		fmt.Fprintf(c.stdout, "pipberry %s: agent %s, cluster %s, serving %s (%s)\n", version, info.Agent, info.Cluster, info.URL, info.Store)
	}
	if !info.Auth && !loopback(ln.Addr()) {
		fmt.Fprintf(c.stderr, "warning: no bearer tokens configured and %s is reachable from other hosts\n", ln.Addr())
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	leave, stop := context.WithTimeout(context.Background(), leaveTimeout)
	defer stop()
	if err := a.Leave(leave); err != nil {
		fmt.Fprintf(c.stderr, "warning: stopping before every group was handed over: %v\n", err)
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func loopback(addr net.Addr) bool {
	tcp, ok := addr.(*net.TCPAddr)
	return ok && tcp.IP.IsLoopback()
}
