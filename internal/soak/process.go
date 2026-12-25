package soak

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackeddisciple/pipberry/internal/detach"
)

// process is a pipberry that is started, stopped and killed, always at the
// same address.
type process struct {
	name, url string
	program   string
	args, env []string
	logs      string
	// died is told when it ends and nobody asked it to.
	died func(why string)

	mu   sync.Mutex
	cmd  *exec.Cmd
	done chan struct{}
	err  error
	// asked: its end is no surprise.
	asked bool
}

// start returns once it answers.
func (p *process) start(ctx context.Context) error {
	log, err := os.OpenFile(filepath.Join(p.logs, p.name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer log.Close()
	cmd, done := exec.Command(p.program, p.args...), make(chan struct{})
	cmd.Env, cmd.Stdout, cmd.Stderr = p.env, log, log
	detach.Command(cmd)
	if err := cmd.Start(); err != nil {
		return err
	}
	p.mu.Lock()
	p.cmd, p.done, p.err, p.asked = cmd, done, nil, false
	p.mu.Unlock()
	go func() {
		err := cmd.Wait()
		p.mu.Lock()
		p.err = err
		surprise := !p.asked
		p.mu.Unlock()
		close(done)
		if surprise {
			p.died(fmt.Sprintf("%s ended by itself: %v\n%s", p.name, err, p.tail()))
		}
	}()
	for {
		if healthy(ctx, p.url) {
			return nil
		}
		select {
		case <-done:
			return fmt.Errorf("%s did not start", p.name)
		case <-ctx.Done():
			return fmt.Errorf("%s does not answer: %w", p.name, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func healthy(ctx context.Context, url string) bool {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/healthz", nil)
	if err != nil {
		return false
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	_ = res.Body.Close()
	return res.StatusCode == http.StatusOK
}

// end sends sig and waits. One that is asked to stop has to do so in time and
// without an error.
func (p *process) end(sig syscall.Signal, within time.Duration) error {
	p.mu.Lock()
	cmd, done := p.cmd, p.done
	p.asked = true
	p.mu.Unlock()
	if cmd == nil {
		return nil
	}
	if err := cmd.Process.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	select {
	case <-done:
	case <-time.After(within):
		_ = cmd.Process.Kill()
		<-done
		return fmt.Errorf("%s did not stop within %v\n%s", p.name, within, p.tail())
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if sig != syscall.SIGKILL && p.err != nil {
		return fmt.Errorf("%s was asked to stop: %w\n%s", p.name, p.err, p.tail())
	}
	return nil
}

func (p *process) up() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil {
		return false
	}
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

// resident is the memory it has in RAM, as the system sees it.
func (p *process) resident() uint64 {
	p.mu.Lock()
	cmd := p.cmd
	p.mu.Unlock()
	if cmd == nil {
		return 0
	}
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(cmd.Process.Pid)).Output()
	if err != nil {
		return 0
	}
	kib, _ := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
	return kib << 10
}

// tail is the end of its log.
func (p *process) tail() string {
	raw, _ := os.ReadFile(filepath.Join(p.logs, p.name+".log"))
	raw = bytes.TrimSpace(raw)
	return string(raw[max(0, len(raw)-2000):])
}
