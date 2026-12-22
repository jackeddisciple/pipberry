package providerlab

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/audit"
	"github.com/jackeddisciple/pipberry/internal/faultproxy"
	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// Simulated is a target in this process, in real time, with the semantics
// of a memory profile.
func Simulated(p memory.Profile, seed uint64) Target {
	w := &simulated{profile: p, seed: seed, meter: store.NewMeter(store.Budget{}), stores: map[string]*memory.Store{}}
	return Target{
		Provider: "simulated-" + p.String(), Local: true, Simulated: true, Meter: w.meter, Faults: w,
		Open: func(_ context.Context, c ClientConfig) (Client, error) {
			if c.Timeout <= 0 {
				c.Timeout = DefaultTimeout
			}
			return &simClient{w: w, mem: w.at(c.Prefix), cfg: c}, nil
		},
		Degrade: func(_ context.Context, on bool) error { w.degrade(on); return nil },
		Audit: func(ctx context.Context, program, prefix string) (*audit.Report, error) {
			objects := map[string][]byte{}
			mem := w.at(prefix)
			for _, o := range store.ListAll(ctx, mem, store.ListRequest{}).Objects {
				objects[o.Key] = mem.Get(ctx, store.GetRequest{Key: o.Key}).Body
			}
			return audit.Snapshot(ctx, program, objects, "--deep")
		},
		Clean: func(context.Context, string) (int, error) { return 0, nil },
	}
}

type simulated struct {
	profile memory.Profile
	seed    uint64
	meter   *store.Meter

	mu       sync.Mutex
	stores   map[string]*memory.Store
	degraded bool
	fault    faultproxy.Fault
}

func (w *simulated) at(prefix string) *memory.Store {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := w.stores[prefix]
	if s == nil {
		s = memory.New(memory.Config{Profile: w.profile, Seed: w.seed})
		s.SetDegraded(w.degraded)
		w.stores[prefix] = s
	}
	return s
}

func (w *simulated) degrade(on bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.degraded = on
	for _, s := range w.stores {
		s.SetDegraded(on)
	}
}

func (w *simulated) Set(_ context.Context, f faultproxy.Fault) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.fault = f
	return nil
}

func (w *simulated) current() faultproxy.Fault {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.fault
}

type simClient struct {
	w   *simulated
	mem *memory.Store
	cfg ClientConfig

	mu      sync.Mutex
	uploads int
	parts   map[string][][]byte
}

var errCut = errors.New("simulated: connection cut")

// send does to call what the fault proxy does to a request on the wire.
func (c *simClient) send(ctx context.Context, op store.Op, reserved bool, call func(context.Context) store.Result) store.Result {
	if err := c.w.meter.Take(op, reserved); err != nil {
		return store.Result{Outcome: store.Exhausted, Code: "BudgetExhausted", Err: err}
	}
	var f faultproxy.Fault
	if c.cfg.Faulty {
		f = c.w.current()
	}
	gaveUp := func() store.Result {
		select {
		case <-ctx.Done():
		case <-time.After(c.cfg.Timeout):
		}
		return store.Result{Outcome: store.Ambiguous, Err: errCut}
	}
	switch {
	case f.Silent:
		return gaveUp()
	case f.Hold >= c.cfg.Timeout:
		time.AfterFunc(f.Hold, func() { call(context.Background()) })
		return gaveUp()
	case f.Hold > 0:
		time.Sleep(f.Hold)
	}
	r := call(ctx)
	if f.LoseReplies {
		return store.Result{Outcome: store.Ambiguous, Err: errCut}
	}
	if f.Slow > 0 {
		time.Sleep(min(f.Slow, c.cfg.Timeout))
		if f.Slow >= c.cfg.Timeout {
			return store.Result{Outcome: store.Ambiguous, Err: errCut}
		}
	}
	return r
}

func (c *simClient) Put(ctx context.Context, req store.PutRequest) store.Result {
	return c.send(ctx, store.OpPut, false, func(ctx context.Context) store.Result { return c.mem.Put(ctx, req) })
}

func (c *simClient) Get(ctx context.Context, req store.GetRequest) store.Result {
	return c.send(ctx, store.OpGet, req.Reserved, func(ctx context.Context) store.Result { return c.mem.Get(ctx, req) })
}

func (c *simClient) Head(ctx context.Context, key string) store.Result {
	return c.send(ctx, store.OpHead, false, func(ctx context.Context) store.Result { return c.mem.Head(ctx, key) })
}

func (c *simClient) List(ctx context.Context, req store.ListRequest) store.Result {
	return c.send(ctx, store.OpList, false, func(ctx context.Context) store.Result { return c.mem.List(ctx, req) })
}

func (c *simClient) Delete(ctx context.Context, key string) store.Result {
	return c.send(ctx, store.OpDelete, false, func(ctx context.Context) store.Result { return c.mem.Delete(ctx, key) })
}

func (c *simClient) CreateUpload(ctx context.Context, _ string) (string, store.Result) {
	var id string
	r := c.send(ctx, store.OpPut, false, func(context.Context) store.Result {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.parts == nil {
			c.parts = map[string][][]byte{}
		}
		c.uploads++
		id = fmt.Sprintf("%p-%d", c, c.uploads)
		c.parts[id] = nil
		return store.Result{Outcome: store.OK, Status: 200}
	})
	return id, r
}

func (c *simClient) UploadPart(ctx context.Context, _, upload string, n int, body []byte) store.Result {
	return c.send(ctx, store.OpPut, false, func(context.Context) store.Result {
		c.mu.Lock()
		defer c.mu.Unlock()
		if len(c.parts[upload]) != n-1 {
			return store.Result{Outcome: store.Fatal, Status: 400, Code: "InvalidPart"}
		}
		c.parts[upload] = append(c.parts[upload], body)
		return store.Result{Outcome: store.OK, Status: 200, ETag: fmt.Sprintf(`"part-%d"`, n)}
	})
}

func (c *simClient) CompleteUpload(ctx context.Context, key, upload string, _ []string) store.Result {
	return c.send(ctx, store.OpPut, false, func(ctx context.Context) store.Result {
		c.mu.Lock()
		var body []byte
		for _, p := range c.parts[upload] {
			body = append(body, p...)
		}
		c.mu.Unlock()
		return c.mem.Put(ctx, store.PutRequest{Key: key, Body: body})
	})
}

func (c *simClient) AbortUpload(ctx context.Context, _, upload string) store.Result {
	return c.send(ctx, store.OpDelete, false, func(context.Context) store.Result {
		c.mu.Lock()
		defer c.mu.Unlock()
		delete(c.parts, upload)
		return store.Result{Outcome: store.OK, Status: 204}
	})
}
