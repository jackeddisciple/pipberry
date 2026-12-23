package providerlab

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/faultproxy"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func (t *trial) fault(f faultproxy.Fault) {
	if err := t.tgt.Faults.Set(t.ctx, f); err != nil {
		t.stop("setting a fault: %v", err)
	}
}

// heal always runs: the next suite needs a working proxy.
func (t *trial) heal() { _ = t.tgt.Faults.Set(context.WithoutCancel(t.ctx), faultproxy.Fault{}) }

// warm opens the client's connection, so that a fault hits the request that
// follows and not a handshake.
func (t *trial) warm(s Client) { t.get(s, "warm") }

var lostResponse = Suite{
	ID: "PL-07", Name: "lost response", Criterion: "an identical retry gets 412, and the read-back matches",
	Project: func(p Params) store.Usage {
		n := uint64(p.part(5))
		return store.Usage{Put: 2 * n, Get: 2 * n}
	},
	Skip: needsProxy,
	run: func(t *trial) {
		defer t.heal()
		faulty, direct := t.client(ClientConfig{Faulty: true}), t.client(ClientConfig{})
		for i := range t.p.part(5) {
			key := fmt.Sprintf("lost/%06d.json", i)
			req := store.PutRequest{Key: key, Body: body("PL-07", i, 0)}
			t.warm(faulty)
			t.fault(faultproxy.Fault{LoseReplies: true})
			first := faulty.Put(t.ctx, req)
			t.fault(faultproxy.Fault{})
			if first.Outcome != store.Ambiguous {
				t.stop("%s: the reply was to be lost, and the client got %v", key, first)
			}
			again, _ := t.settle("put "+key, func() store.Result { return direct.Put(t.ctx, req) })
			got := t.get(direct, key)
			t.tried()
			switch {
			case again.Outcome != store.PreconditionFailed:
				t.violated("%s: an identical retry got %v", key, again)
			case string(got.Body) != string(req.Body):
				t.violated("%s: the read-back holds %q", key, got.Body)
			default:
				t.count("resolved_by_readback", 1)
			}
		}
	},
}

// How long a request is held on the wire at least and at most, and how long
// its client waits.
const (
	heldFor  = 2 * time.Second
	heldMost = 20 * time.Second
	heldOut  = 700 * time.Millisecond
)

// holdFor leaves time to decide the keys while the requests are held. That
// takes fewer requests than warming up did, but PUTs where those were GETs.
func holdFor(warmed time.Duration) time.Duration {
	return min(max(heldFor, 6*warmed), heldMost)
}

// Each held create meets one of three fates once its client has given up:
// nothing else happens, the client retries, or a rival takes the key. Every
// other client hangs up as it gives up. The rest leave their connection
// open, as a front end in the middle would, so their write arrives whole.
var delayedApply = Suite{
	ID: "PL-08", Name: "delayed apply", Criterion: "behavior recorded, and a late write never changes a decided key",
	Project: func(p Params) store.Usage {
		n := uint64(2 * p.part(20))
		return store.Usage{Put: 5 * n, Get: 6 * n}
	},
	Skip: needsProxy,
	run: func(t *trial) {
		n := 6 * t.p.part(20)
		for from := 0; from < n; from += inFlight {
			t.holdBatch(from, min(inFlight, n-from))
		}
	},
}

type heldWrite struct {
	n      int
	key    string
	client Client
	// late is what the held request got in the end, decided what a retry
	// or a rival got meanwhile.
	late, decided store.Result
}

func (h *heldWrite) fate() string { return []string{"alone", "retry", "rival"}[h.n%3] }

func (h *heldWrite) hangsUp() bool { return h.n/3%2 == 0 }

func (h *heldWrite) mine() []byte { return body("PL-08", h.n, 0) }

func (h *heldWrite) rivals() []byte { return body("PL-08", h.n, 1) }

func (t *trial) holdBatch(from, size int) {
	defer t.heal()
	direct := t.client(ClientConfig{})
	writes := make([]*heldWrite, size)
	warming := time.Now()
	t.each(size, 16, func(i int) {
		h := &heldWrite{n: from + i, key: fmt.Sprintf("held/%06d.json", from+i)}
		wait := heldMost + 5*time.Second
		if h.hangsUp() {
			wait = heldOut
		}
		h.client = t.client(ClientConfig{Faulty: true, Timeout: wait})
		t.warm(h.client)
		writes[i] = h
	})
	hold := holdFor(time.Since(warming))
	t.fault(faultproxy.Fault{Hold: hold})
	var landed sync.WaitGroup
	defer landed.Wait()
	sent := time.Now()
	for _, h := range writes {
		landed.Go(func() { h.late = h.client.Put(t.ctx, store.PutRequest{Key: h.key, Body: h.mine()}) })
	}
	t.sleep(heldOut)
	t.each(size, 16, func(i int) {
		h := writes[i]
		req := store.PutRequest{Key: h.key, Body: h.mine()}
		switch h.fate() {
		case "alone":
			return
		case "rival":
			req.Body = h.rivals()
		}
		h.decided, _ = t.settle("put "+h.key, func() store.Result { return direct.Put(t.ctx, req) })
	})
	if took := time.Since(sent); took > hold {
		t.stop("deciding the keys took %v, longer than the %v requests are held", took, hold)
	}
	landed.Wait()
	t.sleep(time.Until(sent.Add(hold + time.Second)))
	t.fault(faultproxy.Fault{})
	t.each(size, 16, func(i int) { t.judgeHeld(writes[i], t.get(direct, writes[i].key)) })
}

func (t *trial) judgeHeld(h *heldWrite, got store.Result) {
	t.tried()
	end := map[bool]string{true: "hung_up", false: "left_open"}[h.hangsUp()]
	holds := string(got.Body)
	switch h.fate() {
	case "alone":
		switch {
		case got.Outcome == store.NotFound:
			t.count(end+"_never_landed", 1)
			if h.late.Outcome == store.OK {
				t.violated("%s: a late create got %v, and the key is missing", h.key, h.late)
			}
		case holds != string(h.mine()):
			t.violated("%s: holds %q, which nobody wrote", h.key, holds)
		default:
			t.count(end+"_landed_late", 1)
		}
	case "retry":
		if holds != string(h.mine()) {
			t.violated("%s: its retry got %v, and the key holds %q", h.key, h.decided, holds)
		}
	case "rival":
		want := h.rivals()
		if h.decided.Outcome != store.OK {
			want = h.mine()
		}
		if holds != string(want) {
			t.violated("%s: a rival got %v, and the key holds %q", h.key, h.decided, holds)
		}
	}
	if h.decided.Outcome == store.OK && h.late.Outcome != 0 {
		t.count(end+"_late_"+h.late.Outcome.String(), 1)
		if h.late.Outcome == store.OK {
			t.violated("%s: a late create was told OK after the key was taken", h.key)
		}
	}
}

// inFlight is how many requests are held at the same time.
const inFlight = 60

func (t *trial) sleep(d time.Duration) {
	select {
	case <-t.ctx.Done():
		panic(abort{context.Cause(t.ctx)})
	case <-time.After(d):
	}
}
