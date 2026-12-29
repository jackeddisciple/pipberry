package main

import (
	"cmp"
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
	"go.opentelemetry.io/otel"

	"github.com/jackeddisciple/pipberry/internal/budget"
	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/core/reader"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/liveness"
	"github.com/jackeddisciple/pipberry/internal/metrics"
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
	cfg    config.Config
	bucket *bucket
	agent  string
	listen string
	tokens *server.Tokens
	secure *server.TLS
}

// bucket is a store a command opened.
type bucket struct {
	store store.Store
	tag   string
	tally *store.Tally
	// times is empty for a snapshot directory.
	times *server.StoreTimes
	// provider and meter are empty without a budget, month is without a
	// ledger.
	provider string
	meter    *store.Meter
	month    *budget.Run
	close    func()
}

// metrics are what a scrape tells about the bucket.
func (b *bucket) metrics() ([]metrics.Source, error) {
	var lists []*store.Profile
	for _, name := range profiles.Names() {
		p, err := profiles.Load(name)
		if err != nil {
			return nil, err
		}
		lists = append(lists, p)
	}
	out := []metrics.Source{server.Requests(b.tally, lists...), metrics.Process, metrics.Runtime}
	if b.times != nil {
		out = append(out, b.times.Metrics)
	}
	if b.meter != nil {
		var month server.Capped
		if b.month != nil {
			month = b.month
		}
		out = append(out, server.BudgetUse(b.provider, b.meter, month))
	}
	return out, nil
}

// watch has see hear of every request too. It is called before there are any.
func (b *bucket) watch(see func(store.Exchange)) {
	before := b.tally.See
	b.tally.See = func(x store.Exchange) {
		before(x)
		see(x)
	}
}

// access is how a command gets at the bucket of a config.
type access struct {
	allowSpend, allowUnsafe bool
	needs                   budget.Spent
	about                   string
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
			log := server.NewLogger(c.stderr, cfg.Telemetry.LogFormat, cfg.Telemetry.LogLevel).With("agent", opts.agent)
			if opts.tokens, opts.secure, err = c.guarded(cfg.Server, log); err != nil {
				return err
			}
			if opts.bucket, err = c.openStore(cmd.Context(), cfg, access{allowSpend: allowSpend, allowUnsafe: allowUnsafe, needs: idleHour(cfg), about: "an hour of an idle agent"}); err != nil {
				return err
			}
			defer opts.bucket.close()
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
	var origins []string
	cmd := &cobra.Command{
		Use:   "dev",
		Short: "Run a local single-agent cluster on an in-memory store or local MinIO",
		Args:  noArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg := config.Defaults()
			cfg.Cluster = "dev"
			cfg.Write.MaxBatchDelay = config.Duration(5 * time.Millisecond)
			cfg.Telemetry = config.Telemetry{LogLevel: slog.LevelWarn, LogFormat: server.LogText}
			cfg.Server.AllowOrigins = origins
			if err := cfg.Validate(); err != nil {
				return usageError{err}
			}
			opts := serveOptions{cfg: cfg, agent: "dev", listen: listen, bucket: inMemory()}
			if useMinIO {
				var err error
				if opts.bucket, err = c.devMinIO(cmd.Context()); err != nil {
					return err
				}
			}
			return c.serve(cmd.Context(), opts)
		},
	}
	cmd.Flags().StringVar(&listen, "listen", c.getenv("PIPBERRY_SERVER_LISTEN", "127.0.0.1:9090"), "address to serve on; or set PIPBERRY_SERVER_LISTEN")
	cmd.Flags().BoolVar(&useMinIO, "minio", false, "use MinIO from make minio-up instead of memory")
	cmd.Flags().StringSliceVar(&origins, "allow-origin", []string{"localhost"}, "whose pages may call it from a browser: https://app.example.com, localhost for any port of this machine, or *")
	return cmd
}

// tallied is a tally that also keeps the time.
func tallied() (*store.Tally, *server.StoreTimes) {
	times := server.NewStoreTimes()
	return &store.Tally{See: times.Observe}, times
}

func inMemory() *bucket {
	t, times := tallied()
	return &bucket{store: store.Counted(memory.New(memory.Config{}), t), tally: t, times: times, tag: "in-memory store, gone on exit", close: func() {}}
}

func (c *cli) devMinIO(ctx context.Context) (*bucket, error) {
	endpoint := c.getenv("PIPBERRY_S3_ENDPOINT", devMinIO)
	if !s3.Local(endpoint) {
		return nil, usagef("dev --minio only uses a local endpoint, not %s", endpoint)
	}
	t, times := tallied()
	s, err := s3.New(ctx, s3.Config{
		Endpoint: endpoint, Bucket: "pipberry-dev", Prefix: "dev", PathStyle: true, Tally: t,
		AccessKey: c.getenv("PIPBERRY_S3_ACCESS_KEY", devAccessKey), SecretKey: c.getenv("PIPBERRY_S3_SECRET_KEY", devSecretKey),
	})
	if err == nil {
		err = s.EnsureBucket(ctx)
	}
	if err != nil {
		return nil, fmt.Errorf("MinIO at %s: %w (start it with make minio-up)", endpoint, err)
	}
	return &bucket{store: s, tally: t, times: times, tag: "MinIO at " + endpoint + ", bucket pipberry-dev under dev/", close: func() {}}, nil
}

// openStore opens the bucket of a config. One that somebody bills for needs
// allowSpend, and gets no more than the budget allows.
func (c *cli) openStore(ctx context.Context, cfg config.Config, a access) (*bucket, error) {
	sc := cfg.Storage
	if sc.Provider == "memory" {
		return inMemory(), nil
	}
	prof, err := profiles.Load(sc.Profile)
	if err != nil {
		return nil, usageError{err}
	}
	unsafe, err := prof.Admit(a.allowUnsafe)
	if err != nil {
		return nil, fmt.Errorf("%w (pass --allow-unsafe to run anyway)", err)
	}
	if unsafe {
		fmt.Fprintf(c.stderr, "warning: %s is marked unsupported for authoritative mode\n", prof.Provider)
	}
	endpoint := cmp.Or(sc.Endpoint, prof.Endpoint)
	local := s3.Local(endpoint)
	if !local && !a.allowSpend {
		return nil, refuseRemote(endpoint)
	}
	tally, times := tallied()
	b := &bucket{tally: tally, times: times, provider: prof.Provider, tag: fmt.Sprintf("%s bucket %s under %s/ at %s", prof.Provider, sc.Bucket, strings.Trim(sc.Prefix, "/"), endpoint), close: func() {}}
	switch caps, on := perRun(cfg.Budget, local); {
	case !on:
	case local:
		b.meter = store.NewMeter(store.Budget{ClassA: caps.ClassA, ClassB: caps.ClassB, Reserve: budget.ReserveOf(caps.ClassB)})
	default:
		may, err := c.allow(errand{profile: prof, bucket: sc.Bucket, limits: cfg.Budget, needs: a.needs, about: a.about})
		if err != nil {
			return nil, err
		}
		b.meter, b.month, b.close = may.meter, may.month, may.close
	}
	b.store, err = s3.New(ctx, s3.Config{
		Endpoint: endpoint, Region: sc.Region, Bucket: sc.Bucket, Prefix: sc.Prefix, PathStyle: sc.PathStyle,
		RequestTimeout: sc.RequestTimeout.D(), Meter: b.meter, Tally: b.tally,
		AccessKey: c.getenv("PIPBERRY_S3_ACCESS_KEY", ""), SecretKey: c.getenv("PIPBERRY_S3_SECRET_KEY", ""),
	})
	if err != nil {
		b.close()
		return nil, err
	}
	return b, nil
}

// guarded reads who may connect and how. Tokens come from
// PIPBERRY_SERVER_TOKENS (comma separated, each good for everything) and
// server.tokens_file.
func (c *cli) guarded(s config.Server, log *slog.Logger) (*server.Tokens, *server.TLS, error) {
	var bare []string
	for t := range strings.SplitSeq(c.getenv("PIPBERRY_SERVER_TOKENS", ""), ",") {
		if t = strings.TrimSpace(t); t != "" {
			bare = append(bare, t)
		}
	}
	tokens, err := server.ReadTokens(s.TokensFile, bare, log)
	if err != nil {
		return nil, nil, fmt.Errorf("server.tokens_file: %w", err)
	}
	secure, err := server.NewTLS(server.TLSFiles{Cert: s.TLSCertFile, Key: s.TLSKeyFile, ClientCA: s.TLSClientCAFile, CA: s.TLSCAFile}, log)
	if err != nil {
		return nil, nil, fmt.Errorf("server.tls: %w", err)
	}
	return tokens, secure, nil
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

func scheme(s config.Server) string {
	if s.TLSCertFile != "" {
		return "https://"
	}
	return "http://"
}

// advertised is the URL other hosts reach a listener at. One on every
// address is reached by the host name.
func advertised(s config.Server, addr net.Addr) string {
	if s.AdvertiseURL != "" {
		return s.AdvertiseURL
	}
	tcp, ok := addr.(*net.TCPAddr)
	if !ok || !tcp.IP.IsUnspecified() {
		return scheme(s) + addr.String()
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "127.0.0.1"
	}
	return scheme(s) + net.JoinHostPort(host, strconv.Itoa(tcp.Port))
}

func agentConfig(o serveOptions, cache reader.Cache, addr net.Addr, log *slog.Logger) server.AgentConfig {
	cfg := o.cfg
	var stride format.Stride
	if cfg.GC.PruneChain {
		stride = format.DefaultPruneStride
	}
	ac := server.AgentConfig{
		Cluster: cfg.Cluster, Agent: o.agent, Store: o.bucket.store, Version: version, Logger: log,
		Writer: writer.Config{
			MaxBatchBytes: int(cfg.Write.MaxBatchBytes), MaxBatchDelay: cfg.Write.MaxBatchDelay.D(), InlineBytes: int(cfg.Write.InlineThreshold), Shared: cfg.Write.SharedSegments,
			CommitDeadline: cfg.Storage.CommitDeadline.D(),
			IdleProbe:      server.DefaultIdleProbe, MinDwell: cfg.Liveness.MinDwell.D(),
			CheckpointEvery: uint64(cfg.Checkpoint.EveryGenerations), CheckpointBlocks: server.DefaultCheckpointBlocks, CheckpointInterval: cfg.Checkpoint.MaxInterval.D(),
			HintEvery: server.DefaultHintEvery, HintInterval: server.DefaultHintInterval,
		},
		Reader: reader.Config{Cache: cache, RefreshInterval: cfg.Read.HeadRefresh.D()},
		Liveness: &liveness.Config{
			Endpoint: advertised(cfg.Server, addr), Heartbeat: cfg.Liveness.HeartbeatInterval.D(), Listing: cfg.Liveness.ListingInterval.D(),
			Lease: cfg.Liveness.LeaseTimeout.D(), MinDwell: cfg.Liveness.MinDwell.D(),
		},
		Catalog:       topics.Config{Deadline: cfg.Storage.CommitDeadline.D(), PruneStride: stride},
		MaxGroupBytes: int64(cfg.Write.GroupBuffer), MaxAgentBytes: int64(cfg.Write.AgentBuffer),
		RetentionInterval: cfg.Retention.CheckInterval.D(),
	}
	if m := o.bucket.meter; m != nil {
		ac.Budget = m.Open
	}
	return ac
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
	log := server.NewLogger(c.stderr, o.cfg.Telemetry.LogFormat, o.cfg.Telemetry.LogLevel)
	o.bucket.watch(server.LogRequests(log.With("agent", o.agent)))
	sources, err := o.bucket.metrics()
	if err != nil {
		return err
	}
	cache := server.NewBlockCache(int64(o.cfg.Read.Cache))
	sources = append(sources, server.CacheUse(cache))
	ln, err := net.Listen("tcp", o.listen)
	if err != nil {
		return err
	}
	ac := agentConfig(o, cache, ln.Addr(), log)
	if to := o.cfg.Telemetry.OTLPEndpoint; to != "" {
		traces, err := server.NewTraces(ctx, server.TracesConfig{Endpoint: to, Ratio: o.cfg.Telemetry.TraceRatio, Agent: o.agent, Cluster: o.cfg.Cluster, Version: version})
		if err != nil {
			ln.Close()
			return err
		}
		otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { log.Warn("traces", "err", err) }))
		defer func() {
			last, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = traces.Shutdown(last)
		}()
		ac.Traces = traces
	}
	a, err := server.StartAgent(ctx, ac)
	if err != nil {
		ln.Close()
		return err
	}
	defer a.Close()
	srv := server.NewHTTPServer(o.listen, server.NewHandler(a, server.HTTPConfig{Tokens: o.tokens, ForwardToOwner: o.cfg.Server.ForwardToOwner, TLS: o.secure, Metrics: sources, AllowOrigins: o.cfg.Server.AllowOrigins}), o.secure, log)
	done := make(chan error, 1)
	go func() { done <- server.Serve(srv, ln) }()

	info := serving{Agent: a.ID(), Cluster: a.Cluster(), URL: scheme(o.cfg.Server) + ln.Addr().String(), Store: o.bucket.tag, Auth: o.tokens != nil}
	if c.json {
		_ = c.printJSON(info)
	} else {
		fmt.Fprintf(c.stdout, "pipberry %s: agent %s, cluster %s, serving %s (%s)\n", version, info.Agent, info.Cluster, info.URL, info.Store)
	}
	if !loopback(ln.Addr()) {
		switch s := o.cfg.Server; {
		case !info.Auth && s.TLSClientCAFile == "":
			log.Warn("no bearer tokens configured, and other hosts can reach this one", "listen", ln.Addr().String())
		case s.TLSCertFile == "":
			log.Warn("tokens and records go over the network in the clear without server.tls_cert_file", "listen", ln.Addr().String())
		}
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}
	leave, stop := context.WithTimeout(context.Background(), leaveTimeout)
	defer stop()
	if err := a.Leave(leave); err != nil {
		log.Warn("stopping before every group was handed over", "err", err)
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
