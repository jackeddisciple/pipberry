package bench

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/jackeddisciple/pipberry/internal/config"
	"github.com/jackeddisciple/pipberry/internal/metrics"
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
}

type agent struct {
	id, config string
	url        string
	cmd        *exec.Cmd
	log        bytes.Buffer
	done       chan struct{}
	err        error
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
		ag := &agent{id: fmt.Sprintf("bench-%d", i+1), config: filepath.Join(a.dir, fmt.Sprintf("agent-%d.yaml", i+1))}
		cfg.Server.AgentID = ag.id
		raw, err := yaml.Marshal(cfg)
		if err != nil {
			return err
		}
		if err := os.WriteFile(ag.config, raw, 0o600); err != nil {
			return err
		}
		a.all = append(a.all, ag)
		if err := a.launch(ctx, ag, "127.0.0.1:0"); err != nil {
			return err
		}
	}
	return nil
}

// launch starts an agent and waits for the line that says where it serves.
func (a *Agents) launch(ctx context.Context, ag *agent, listen string) error {
	args := append([]string{"server", "start", "--json", "--config", ag.config, "--listen", listen}, a.Args...)
	ag.cmd, ag.done, ag.err = exec.Command(a.Program, args...), make(chan struct{}), nil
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
				if ag.err != nil {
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
	CPUSeconds  float64
	// MaxMemory is that of the largest agent.
	MaxMemory float64
}

// Totals asks every agent that is up.
func (a *Agents) Totals(ctx context.Context) (Totals, error) {
	t := Totals{Sent: map[string]float64{}, Bytes: map[string]float64{}}
	for _, url := range a.URLs() {
		samples, err := scrape(ctx, url)
		if err != nil {
			return t, err
		}
		for _, s := range samples {
			what := s.Labels["op"] + " " + s.Labels["prefix_class"]
			switch s.Name {
			case "pipberry_store_requests_total":
				t.Sent[what] += s.Value
			case "pipberry_store_bytes_total":
				t.Bytes[what] += s.Value
			case "process_cpu_seconds_total":
				t.CPUSeconds += s.Value
			case "process_max_resident_memory_bytes":
				t.MaxMemory = max(t.MaxMemory, s.Value)
			}
		}
	}
	return t, nil
}

func scrape(ctx context.Context, url string) ([]metrics.Sample, error) {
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
func (t Totals) Minus(before Totals) Totals {
	less := func(a, b map[string]float64) map[string]float64 {
		out := map[string]float64{}
		for k, v := range a {
			if d := v - b[k]; d > 0 {
				out[k] = d
			}
		}
		return out
	}
	return Totals{Sent: less(t.Sent, before.Sent), Bytes: less(t.Bytes, before.Bytes), CPUSeconds: t.CPUSeconds - before.CPUSeconds, MaxMemory: t.MaxMemory}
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

// acquainted waits until every agent knows all the others, so that each
// group is opened where it belongs and has no reason to move.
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
