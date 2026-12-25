package bench

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/freeport"
	"github.com/jackeddisciple/pipberry/internal/metrics"
	"github.com/jackeddisciple/pipberry/internal/store"
	pipberry "github.com/jackeddisciple/pipberry/sdk/go"
)

// Agents are processes that share a bucket.
type Agents struct {
	// Program is pipberry. Args come after server start, and Env replaces the
	// environment.
	Program string
	Args    []string
	Env     []string

	dir string
	all []*agent
	// gone is what agents did before they crashed.
	gone Totals
}

type agent struct {
	id, config string
	url        string
	cmd        *exec.Cmd
	log        bytes.Buffer
	done       chan struct{}
	err        error
	crashed    bool
}

// Start runs n agents with cfg, and returns once each of them serves.
func (a *Agents) Start(ctx context.Context, cfg config.Config, n int) (err error) {
	if a.dir, err = os.MkdirTemp("", "pipberry-bench-"); err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, a.Stop())
		}
	}()
	for i := range n {
		ag := &agent{id: agentName(i), config: filepath.Join(a.dir, agentName(i)+".yaml")}
		cfg.Server.AgentID = ag.id
		raw, err := yaml.Marshal(cfg)
		if err != nil {
			return err
		}
		if err := os.WriteFile(ag.config, raw, 0o600); err != nil {
			return err
		}
		port, err := freeport.Get()
		if err != nil {
			return err
		}
		a.all = append(a.all, ag)
		if err := a.launch(ctx, ag, "127.0.0.1:"+port); err != nil {
			return err
		}
	}
	return nil
}

func agentName(i int) string { return fmt.Sprintf("bench-%d", i+1) }

// launch starts an agent and waits for the line that says where it serves.
func (a *Agents) launch(ctx context.Context, ag *agent, listen string) error {
	args := append([]string{"server", "start", "--json", "--config", ag.config, "--listen", listen}, a.Args...)
	ag.cmd, ag.done, ag.err, ag.crashed = exec.Command(a.Program, args...), make(chan struct{}), nil, false
	ag.log.Reset()
	ag.cmd.Env, ag.cmd.Stderr = a.Env, &ag.log
	out, err := ag.cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := ag.cmd.Start(); err != nil {
		return err
	}
	serving := make(chan string, 1)
	go func() {
		var at struct {
			URL string `json:"url"`
		}
		_ = json.NewDecoder(out).Decode(&at)
		serving <- at.URL
		ag.err = ag.cmd.Wait()
		close(ag.done)
	}()
	select {
	case ag.url = <-serving:
	case <-ctx.Done():
		return ctx.Err()
	}
	if ag.url == "" {
		<-ag.done
		return fmt.Errorf("agent %s did not start: %w\n%s", ag.id, cmp.Or(ag.err, errors.New("it ended")), bytes.TrimSpace(ag.log.Bytes()))
	}
	return nil
}

// crash ends an agent at once, like a machine that lost power.
func (a *Agents) crash(ctx context.Context, ag *agent) error {
	last, err := ag.totals(ctx)
	if err != nil {
		return err
	}
	a.gone = a.gone.plus(last)
	ag.crashed = true
	if err := ag.cmd.Process.Kill(); err != nil {
		return err
	}
	<-ag.done
	return nil
}

// revive starts an agent that crashed again, at the same address.
func (a *Agents) revive(ctx context.Context, ag *agent) error {
	at, err := url.Parse(ag.url)
	if err != nil {
		return err
	}
	return a.launch(ctx, ag, at.Host)
}

func (ag *agent) up() bool {
	select {
	case <-ag.done:
		return false
	default:
		return true
	}
}

// URLs are where the agents serve that are up.
func (a *Agents) URLs() []string {
	var out []string
	for _, ag := range a.all {
		if ag.up() {
			out = append(out, ag.url)
		}
	}
	return out
}

func (a *Agents) ids() []string {
	out := make([]string, len(a.all))
	for i, ag := range a.all {
		out[i] = ag.id
	}
	return out
}

// Stop interrupts the agents, so that they settle what they accepted, and
// waits until they are gone.
func (a *Agents) Stop() error {
	var wg sync.WaitGroup
	errs := make([]error, len(a.all))
	for i, ag := range a.all {
		if ag.cmd == nil || ag.cmd.Process == nil {
			continue
		}
		wg.Go(func() {
			if !ag.up() {
				if ag.err != nil && !ag.crashed {
					errs[i] = fmt.Errorf("agent %s: %w\n%s", ag.id, ag.err, bytes.TrimSpace(ag.log.Bytes()))
				}
				return
			}
			_ = ag.cmd.Process.Signal(os.Interrupt)
			select {
			case <-ag.done:
			case <-time.After(30 * time.Second):
				_ = ag.cmd.Process.Kill()
				<-ag.done
				errs[i] = fmt.Errorf("agent %s did not stop", ag.id)
			}
		})
	}
	wg.Wait()
	a.all = nil
	return errors.Join(append(errs, os.RemoveAll(a.dir))...)
}

// Totals is what agents did since they started, summed over them.
type Totals struct {
	// Sent counts requests by operation and kind of object, such as put
	// commit, and Bytes their bodies.
	Sent, Bytes map[string]float64
	// Unclear are the requests nobody knows the outcome of, because no
	// answer came or none that says.
	Unclear map[string]float64
	// Hits and Misses are blocks that the read cache had, and those it had not.
	Hits, Misses float64
	CPUSeconds   float64
	// MaxMemory is that of the largest agent.
	MaxMemory float64
}

// Totals asks every agent that is up, and counts those that crashed.
func (a *Agents) Totals(ctx context.Context) (Totals, error) {
	all := a.gone
	for _, ag := range a.all {
		if !ag.up() {
			continue
		}
		t, err := ag.totals(ctx)
		if err != nil {
			return all, err
		}
		all = all.plus(t)
	}
	return all, nil
}

func (ag *agent) totals(ctx context.Context) (Totals, error) {
	t := Totals{Sent: map[string]float64{}, Bytes: map[string]float64{}, Unclear: map[string]float64{}}
	samples, err := Scrape(ctx, ag.url)
	if err != nil {
		return t, err
	}
	for _, s := range samples {
		what := s.Labels["op"] + " " + s.Labels["prefix_class"]
		switch s.Name {
		case "pipberry_store_requests_total":
			t.Sent[what] += s.Value
			if s.Labels["outcome"] == store.Ambiguous.String() {
				t.Unclear[what] += s.Value
			}
		case "pipberry_store_bytes_total":
			t.Bytes[what] += s.Value
		case "pipberry_cache_hits_total":
			t.Hits = s.Value
		case "pipberry_cache_misses_total":
			t.Misses = s.Value
		case "process_cpu_seconds_total":
			t.CPUSeconds = s.Value
		case "process_max_resident_memory_bytes":
			t.MaxMemory = s.Value
		}
	}
	return t, nil
}

// Scrape reads the metrics that are served at url.
func Scrape(ctx context.Context, url string) ([]metrics.Sample, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/metrics", nil)
	if err != nil {
		return nil, err
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: %s", req.URL, res.Status)
	}
	return metrics.Read(res.Body)
}

// Minus is what happened between two looks at the same agents.
func (t Totals) Minus(before Totals) Totals { return t.with(before, -1) }

func (t Totals) plus(o Totals) Totals { return t.with(o, 1) }

func (t Totals) with(o Totals, sign float64) Totals {
	sum := func(a, b map[string]float64) map[string]float64 {
		out := maps.Clone(a)
		for k, v := range b {
			if out == nil {
				out = map[string]float64{}
			}
			if out[k] += sign * v; out[k] == 0 {
				delete(out, k)
			}
		}
		return out
	}
	return Totals{
		Sent: sum(t.Sent, o.Sent), Bytes: sum(t.Bytes, o.Bytes), Unclear: sum(t.Unclear, o.Unclear),
		Hits: t.Hits + sign*o.Hits, Misses: t.Misses + sign*o.Misses,
		CPUSeconds: t.CPUSeconds + sign*o.CPUSeconds, MaxMemory: max(t.MaxMemory, o.MaxMemory),
	}
}

// Op sums the requests of an operation over all kinds of objects.
func (t Totals) Op(op string) float64 {
	var n float64
	for k, v := range t.Sent {
		if strings.HasPrefix(k, op+" ") {
			n += v
		}
	}
	return n
}

// acquainted waits until every agent knows all the others, so that no group
// has a reason to move from where it belongs.
func (a *Agents) acquainted(ctx context.Context) error {
	for _, url := range a.URLs() {
		c, err := pipberry.Dial(ctx, url)
		if err != nil {
			return err
		}
		for {
			known, err := c.Agents(ctx)
			live := 0
			for _, k := range known {
				if k.State == "live" {
					live++
				}
			}
			if err == nil && live == len(a.all) {
				break
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("%s knows %d of %d agents: %w", url, live, len(a.all), cmp.Or(err, ctx.Err()))
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	return nil
}
