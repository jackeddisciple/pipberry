// Package config loads pipberry.yaml: defaults, then the file with unknown
// keys rejected, then PIPBERRY_<SECTION>_<KEY> environment overrides.
package config

import (
	"bytes"
	"encoding"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const EnvPrefix = "PIPBERRY_"

type Config struct {
	Cluster    string     `yaml:"cluster"`
	Storage    Storage    `yaml:"storage"`
	Budget     Budget     `yaml:"budget"`
	Server     Server     `yaml:"server"`
	Write      Write      `yaml:"write"`
	Read       Read       `yaml:"read"`
	Liveness   Liveness   `yaml:"liveness"`
	Checkpoint Checkpoint `yaml:"checkpoint"`
	Retention  Retention  `yaml:"retention"`
	GC         GC         `yaml:"gc"`
	Telemetry  Telemetry  `yaml:"telemetry"`
	Simulation Simulation `yaml:"simulation"`
}

type Storage struct {
	Provider       string   `yaml:"provider"`
	Endpoint       string   `yaml:"endpoint"`
	Bucket         string   `yaml:"bucket"`
	Region         string   `yaml:"region"`
	Prefix         string   `yaml:"prefix"`
	Profile        string   `yaml:"profile"`
	PathStyle      bool     `yaml:"path_style"`
	RequestTimeout Duration `yaml:"request_timeout"`
	CommitDeadline Duration `yaml:"commit_deadline"`
}

type Budget struct {
	Enabled Switch `yaml:"enabled"`
	// PerMonth is from_profile: the provider's free tier, unless pipberry
	// budget set says otherwise.
	PerMonth     string  `yaml:"per_month"`
	PerRunClassA int64   `yaml:"per_run_class_a"`
	PerRunClassB int64   `yaml:"per_run_class_b"`
	MaxSpendUSD  float64 `yaml:"max_spend_usd"`
}

type Server struct {
	Listen  string `yaml:"listen"`
	AgentID string `yaml:"agent_id"`
	// AdvertiseURL is where clients and other agents reach this agent. Empty
	// means the listen address, or the host name if that is every address.
	AdvertiseURL   string `yaml:"advertise_url"`
	ForwardToOwner bool   `yaml:"forward_to_owner"`
	TokensFile     string `yaml:"tokens_file"`
	// AllowOrigins are whose pages may call the agent from a browser.
	AllowOrigins List `yaml:"allow_origins"`
	// TLSCertFile and TLSKeyFile make the agent speak nothing but TLS. With
	// TLSClientCAFile its clients need a certificate that CA signed. TLSCAFile
	// signs those of the other agents, if no CA of the host does.
	TLSCertFile     string `yaml:"tls_cert_file"`
	TLSKeyFile      string `yaml:"tls_key_file"`
	TLSClientCAFile string `yaml:"tls_client_ca_file"`
	TLSCAFile       string `yaml:"tls_ca_file"`
}

type Write struct {
	MaxBatchBytes   Size     `yaml:"max_batch_bytes"`
	MaxBatchDelay   Duration `yaml:"max_batch_delay"`
	InlineThreshold Size     `yaml:"inline_threshold"`
	SharedSegments  bool     `yaml:"shared_segments"`
	GroupBuffer     Size     `yaml:"group_buffer"`
	AgentBuffer     Size     `yaml:"agent_buffer"`
}

type Read struct {
	Cache       Size     `yaml:"cache"`
	HeadRefresh Duration `yaml:"head_refresh"`
}

type Liveness struct {
	HeartbeatInterval Duration `yaml:"heartbeat_interval"`
	ListingInterval   Duration `yaml:"listing_interval"`
	LeaseTimeout      Duration `yaml:"lease_timeout"`
	MinDwell          Duration `yaml:"min_dwell"`
}

type Checkpoint struct {
	EveryGenerations int64    `yaml:"every_generations"`
	MaxInterval      Duration `yaml:"max_interval"`
}

// Retention is how often owners look for records to trim. What to keep is
// up to each topic.
type Retention struct {
	CheckInterval Duration `yaml:"check_interval"`
}

type GC struct {
	Grace      Duration `yaml:"grace"`
	PruneChain bool     `yaml:"prune_chain"`
}

// Telemetry is what an agent says about itself, next to /metrics.
type Telemetry struct {
	LogLevel  slog.Level `yaml:"log_level"`
	LogFormat string     `yaml:"log_format"`
	// OTLPEndpoint is where traces go. TraceRatio is the share of appends
	// without trouble among them, the others all go.
	OTLPEndpoint string  `yaml:"otlp_endpoint"`
	TraceRatio   float64 `yaml:"trace_ratio"`
}

type Simulation struct {
	Seed    uint64 `yaml:"seed"`
	Profile string `yaml:"profile"`
}

func Defaults() Config {
	return Config{
		Cluster: "cluster-a",
		Storage: Storage{
			Provider: "s3", Endpoint: "http://localhost:19000", Bucket: "pipberry-dev", Region: "auto",
			Prefix: "pipberry/cluster-a", Profile: "minio", PathStyle: true,
			RequestTimeout: Duration(5 * time.Second), CommitDeadline: Duration(time.Minute),
		},
		Budget: Budget{Enabled: Auto, PerMonth: "from_profile", PerRunClassA: 100_000, PerRunClassB: 1_000_000},
		Server: Server{Listen: "0.0.0.0:9090", AllowOrigins: List{}},
		Write: Write{
			MaxBatchBytes: 4 << 20, MaxBatchDelay: Duration(250 * time.Millisecond),
			GroupBuffer: 64 << 20, AgentBuffer: 512 << 20,
		},
		Read:       Read{Cache: 256 << 20, HeadRefresh: Duration(100 * time.Millisecond)},
		Liveness:   Liveness{HeartbeatInterval: Duration(2 * time.Second), ListingInterval: Duration(5 * time.Second), LeaseTimeout: Duration(10 * time.Second), MinDwell: Duration(30 * time.Second)},
		Checkpoint: Checkpoint{EveryGenerations: 1000, MaxInterval: Duration(5 * time.Minute)},
		Retention:  Retention{CheckInterval: Duration(5 * time.Minute)},
		GC:         GC{Grace: Duration(24 * time.Hour)},
		Telemetry:  Telemetry{LogLevel: slog.LevelInfo, LogFormat: "json", TraceRatio: 0.1},
		Simulation: Simulation{Profile: "s3-strong"},
	}
}

// Load reads path (none if empty) over the defaults, applies overrides from
// environ (KEY=VALUE entries, as os.Environ gives), and validates.
func Load(path string, environ []string) (Config, error) {
	cfg := Defaults()
	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return cfg, fmt.Errorf("config: %w", err)
		}
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true)
		if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
			return cfg, fmt.Errorf("config: %s: %w", path, err)
		}
		var extra yaml.Node
		if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
			return cfg, fmt.Errorf("config: %s: one YAML document expected", path)
		}
	}
	if err := applyEnv(&cfg, environ); err != nil {
		return cfg, err
	}
	return cfg, cfg.Validate()
}

func (c *Config) Validate() error {
	bad := func(key, why string, args ...any) error {
		return fmt.Errorf("config: %s: %s", key, fmt.Sprintf(why, args...))
	}
	if err := format.ValidateID(c.Cluster); err != nil {
		return bad("cluster", "%v", err)
	}
	s := c.Storage
	switch s.Provider {
	case "memory":
	case "s3":
		if s.Bucket == "" {
			return bad("storage.bucket", "required for the s3 provider")
		}
		if s.Region == "" {
			return bad("storage.region", "required for the s3 provider")
		}
	default:
		return bad("storage.provider", "%q is not s3 or memory", s.Provider)
	}
	if p := strings.Trim(s.Prefix, "/"); p != "" {
		if err := store.ValidateKey(p); err != nil {
			return bad("storage.prefix", "%v", err)
		}
	}
	if c.Server.AgentID != "" {
		if err := format.ValidateID(c.Server.AgentID); err != nil {
			return bad("server.agent_id", "%v", err)
		}
	}
	if u := c.Server.AdvertiseURL; u != "" {
		if err := format.ValidateEndpoint(u); err != nil {
			return bad("server.advertise_url", "%v", err)
		}
	}
	for _, o := range c.Server.AllowOrigins {
		if u, err := url.Parse(o); o != "*" && o != "localhost" && (err != nil || u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || o != u.Scheme+"://"+u.Host) {
			return bad("server.allow_origins", "%q is not an origin such as https://app.example.com, nor localhost or *", o)
		}
	}
	switch srv := c.Server; {
	case (srv.TLSCertFile == "") != (srv.TLSKeyFile == ""):
		return bad("server.tls_cert_file", "goes with tls_key_file")
	case srv.TLSClientCAFile != "" && srv.TLSCertFile == "":
		return bad("server.tls_client_ca_file", "needs tls_cert_file")
	case srv.TLSCertFile != "" && strings.HasPrefix(srv.AdvertiseURL, "http://"):
		return bad("server.advertise_url", "%s is not https, and with a certificate the agent speaks nothing else", srv.AdvertiseURL)
	}
	if u, err := url.Parse(c.Telemetry.OTLPEndpoint); err != nil || c.Telemetry.OTLPEndpoint != "" && (u.Host == "" || u.Scheme != "http" && u.Scheme != "https") {
		return bad("telemetry.otlp_endpoint", "%q is not an http or https URL", c.Telemetry.OTLPEndpoint)
	}
	w := c.Write
	switch {
	case c.Server.Listen == "":
		return bad("server.listen", "required")
	case c.Budget.MaxSpendUSD < 0 || c.Budget.PerRunClassA < 0 || c.Budget.PerRunClassB < 0:
		return bad("budget", "limits cannot be negative")
	case c.Budget.PerMonth != "from_profile":
		return bad("budget.per_month", "%q is not from_profile; pipberry budget set changes the limit", c.Budget.PerMonth)
	case w.MaxBatchBytes < 1<<10 || w.MaxBatchBytes > 64<<20:
		return bad("write.max_batch_bytes", "%v is not between 1KiB and 64MiB", w.MaxBatchBytes)
	case w.InlineThreshold < 0 || w.InlineThreshold > format.MaxInline:
		return bad("write.inline_threshold", "%v is not between 0 and %v", w.InlineThreshold, Size(format.MaxInline))
	case w.GroupBuffer < w.MaxBatchBytes:
		return bad("write.group_buffer", "%v is smaller than max_batch_bytes", w.GroupBuffer)
	case w.AgentBuffer < w.GroupBuffer:
		return bad("write.agent_buffer", "%v is smaller than group_buffer", w.AgentBuffer)
	case c.Checkpoint.EveryGenerations <= 0:
		return bad("checkpoint.every_generations", "must be positive")
	case c.Telemetry.LogFormat != "json" && c.Telemetry.LogFormat != "text":
		return bad("telemetry.log_format", "%q is not json or text", c.Telemetry.LogFormat)
	case c.Telemetry.TraceRatio < 0 || c.Telemetry.TraceRatio > 1:
		return bad("telemetry.trace_ratio", "%v is not between 0 and 1", c.Telemetry.TraceRatio)
	case c.Simulation.Profile == "":
		return bad("simulation.profile", "required")
	}
	for key, d := range map[string]Duration{
		"storage.request_timeout": s.RequestTimeout, "storage.commit_deadline": s.CommitDeadline,
		"write.max_batch_delay": w.MaxBatchDelay, "read.head_refresh": c.Read.HeadRefresh,
		"liveness.heartbeat_interval": c.Liveness.HeartbeatInterval, "liveness.listing_interval": c.Liveness.ListingInterval, "liveness.lease_timeout": c.Liveness.LeaseTimeout,
		"liveness.min_dwell": c.Liveness.MinDwell, "checkpoint.max_interval": c.Checkpoint.MaxInterval, "gc.grace": c.GC.Grace,
		"retention.check_interval": c.Retention.CheckInterval,
	} {
		if d <= 0 {
			return bad(key, "must be positive")
		}
	}
	if l := c.Liveness; l.LeaseTimeout < 2*l.HeartbeatInterval {
		return bad("liveness.lease_timeout", "%v leaves no room for a missed heartbeat, sent every %v", l.LeaseTimeout.D(), l.HeartbeatInterval.D())
	}
	return nil
}

// ---- environment -----------------------------------------------------------

type leaf struct {
	path  []string
	value reflect.Value
}

func (l leaf) env() string { return EnvPrefix + strings.ToUpper(strings.Join(l.path, "_")) }

func leaves(v reflect.Value, path []string, out []leaf) []leaf {
	t := v.Type()
	for i := range t.NumField() {
		name, _, _ := strings.Cut(t.Field(i).Tag.Get("yaml"), ",")
		f := v.Field(i)
		p := slices.Concat(path, []string{name})
		if f.Kind() == reflect.Struct {
			out = leaves(f, p, out)
			continue
		}
		out = append(out, leaf{path: p, value: f})
	}
	return out
}

// EnvKeys lists every override variable.
func EnvKeys() []string {
	var cfg Config
	var keys []string
	for _, l := range leaves(reflect.ValueOf(&cfg).Elem(), nil, nil) {
		keys = append(keys, l.env())
	}
	return keys
}

// Settings are the values in the given sections by their name in the file,
// such as write.max_batch_delay.
func (c Config) Settings(sections ...string) map[string]string {
	out := map[string]string{}
	for _, l := range leaves(reflect.ValueOf(c), nil, nil) {
		if slices.Contains(sections, l.path[0]) {
			out[strings.Join(l.path, ".")] = fmt.Sprint(l.value.Interface())
		}
	}
	return out
}

func applyEnv(cfg *Config, environ []string) error {
	set := map[string]string{}
	for _, kv := range environ {
		if k, v, ok := strings.Cut(kv, "="); ok && strings.HasPrefix(k, EnvPrefix) {
			set[k] = v
		}
	}
	for _, l := range leaves(reflect.ValueOf(cfg).Elem(), nil, nil) {
		raw, ok := set[l.env()]
		if !ok {
			continue
		}
		if err := setFromString(l.value, raw); err != nil {
			return fmt.Errorf("config: %s=%q: %w", l.env(), raw, err)
		}
	}
	return nil
}

func setFromString(v reflect.Value, raw string) error {
	if u, ok := v.Addr().Interface().(encoding.TextUnmarshaler); ok {
		return u.UnmarshalText([]byte(raw))
	}
	switch v.Kind() {
	case reflect.String:
		v.SetString(raw)
	case reflect.Bool:
		b, err := strconv.ParseBool(raw)
		if err != nil {
			return err
		}
		v.SetBool(b)
	case reflect.Int64:
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return err
		}
		v.SetInt(n)
	case reflect.Uint64:
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return err
		}
		v.SetUint(n)
	case reflect.Float64:
		f, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			return err
		}
		v.SetFloat(f)
	default:
		return fmt.Errorf("unsupported kind %s", v.Kind())
	}
	return nil
}

// ---- units -----------------------------------------------------------------

// Duration is a time.Duration written as "50ms" or "5m".
type Duration time.Duration

func (d Duration) D() time.Duration { return time.Duration(d) }

func (d Duration) String() string { return time.Duration(d).String() }

func (d *Duration) UnmarshalText(b []byte) error {
	v, err := time.ParseDuration(strings.TrimSpace(string(b)))
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

func (d Duration) MarshalText() ([]byte, error) { return []byte(d.String()), nil }

func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: a duration such as 50ms is expected", n.Line)
	}
	if err := d.UnmarshalText([]byte(n.Value)); err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	return nil
}

// List is some strings, separated by commas in the environment.
type List []string

func (l *List) UnmarshalText(b []byte) error {
	*l = List{}
	for s := range strings.SplitSeq(string(b), ",") {
		if s = strings.TrimSpace(s); s != "" {
			*l = append(*l, s)
		}
	}
	return nil
}

// Switch is true, false or auto.
type Switch string

// Auto turns a budget on for stores that are not local.
const Auto Switch = "auto"

// For reports whether it is on for a store that is local or not.
func (s Switch) For(local bool) bool { return s == "true" || s == Auto && !local }

func (s *Switch) UnmarshalText(b []byte) error {
	switch v := strings.TrimSpace(string(b)); v {
	case "auto", "true", "false":
		*s = Switch(v)
		return nil
	default:
		return fmt.Errorf("%q is not auto, true or false", v)
	}
}

func (s *Switch) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: auto, true or false is expected", n.Line)
	}
	if err := s.UnmarshalText([]byte(n.Value)); err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	return nil
}

// Size is a byte count written as 512, 4MiB or 1GB.
type Size int64

var units = []struct {
	suffix string
	mult   int64
}{
	{"TiB", 1 << 40}, {"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10},
	{"TB", 1e12}, {"GB", 1e9}, {"MB", 1e6}, {"KB", 1e3}, {"B", 1},
}

func (s *Size) UnmarshalText(b []byte) error {
	str := strings.TrimSpace(string(b))
	mult := int64(1)
	for _, u := range units {
		if num, ok := strings.CutSuffix(str, u.suffix); ok {
			str, mult = strings.TrimSpace(num), u.mult
			break
		}
	}
	n, err := strconv.ParseInt(str, 10, 64)
	if err != nil || n < 0 {
		return fmt.Errorf("%q is not a size such as 512, 4MiB or 1GB", string(b))
	}
	if n > 0 && mult > (1<<62)/n {
		return fmt.Errorf("%q is too large", string(b))
	}
	*s = Size(n * mult)
	return nil
}

func (s Size) String() string {
	if s == 0 {
		return "0"
	}
	for _, u := range units[:4] {
		if int64(s)%u.mult == 0 {
			return strconv.FormatInt(int64(s)/u.mult, 10) + u.suffix
		}
	}
	return strconv.FormatInt(int64(s), 10) + "B"
}

func (s Size) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

func (s *Size) UnmarshalYAML(n *yaml.Node) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("line %d: a size such as 4MiB is expected", n.Line)
	}
	if err := s.UnmarshalText([]byte(n.Value)); err != nil {
		return fmt.Errorf("line %d: %w", n.Line, err)
	}
	return nil
}
