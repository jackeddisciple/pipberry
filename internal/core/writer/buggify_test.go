package writer

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
)

// buggified runs one writer with site on or off and returns the cluster.
func buggified(t *testing.T, site string, on bool, cfg Config) *cluster {
	t.Helper()
	c := newCluster(t, 1)
	c.clock.SetBuggify(site, on)
	c.d.Record = true
	c.add("w", cfg, nil)
	c.d.RunUntilIdle(time.Minute)
	return c
}

func appends(t *testing.T, c *cluster) int {
	t.Helper()
	_, recs := replay(t, c.bucket())
	n := 0
	for _, r := range recs {
		if r.Kind == format.KindAppend {
			n++
		}
	}
	return n
}

func TestBuggifyTinyBatchesSealsEachRequestAlone(t *testing.T) {
	for _, on := range []bool{false, true} {
		c := buggified(t, env.SiteTinyBatches, on, testConfig())
		a := c.d.Call("w", produce(prodA, 0, 2))
		b := c.d.Call("w", produce(prodB, 0, 2))
		c.d.RunUntilIdle(time.Minute)
		for _, ref := range []core.ClientRef{a, b} {
			if r, _ := c.d.Reply(ref); r.(Result).Code != core.Committed {
				t.Fatalf("on %v: %+v", on, r)
			}
		}
		if want := map[bool]int{false: 1, true: 2}[on]; appends(t, c) != want {
			t.Fatalf("on %v: %d commits, want %d", on, appends(t, c), want)
		}
	}
}

func TestBuggifyDelayCommitWaitsBetweenSegmentAndCommit(t *testing.T) {
	for _, on := range []bool{false, true} {
		c := buggified(t, env.SiteDelayCommit, on, testConfig())
		if r := c.produce("w", produce(prodA, 0, 1)); r.Code != core.Committed {
			t.Fatalf("on %v: %+v", on, r)
		}
		var by core.Event
		for _, e := range c.d.Log() {
			for _, eff := range e.Effects {
				if p, ok := eff.(core.StorePut); ok && p.Key == format.LogKey("orders.g0", 2) && by == nil {
					by = e.Event
				}
			}
		}
		if _, timer := by.(core.TimerFired); timer != on {
			t.Fatalf("on %v: the commit was sent on a %T", on, by)
		}
	}
}

func TestBuggifySlowTakeoverWaitsBeforeItsCreate(t *testing.T) {
	for _, on := range []bool{false, true} {
		c := buggified(t, env.SiteSlowTakeover, on, agentConfig("agent-a"))
		c.produce("w", produce(prodA, 0, 1))
		c.add("b", agentConfig("agent-b"), c.recoverState())
		if r := c.takeOver("b"); r.Code != core.OK {
			t.Fatalf("on %v: %+v", on, r)
		}
		var by core.Event
		for _, e := range c.d.Log() {
			for _, eff := range e.Effects {
				if p, ok := eff.(core.StorePut); ok && p.Key == format.LogKey("orders.g0", 3) && by == nil {
					by = e.Event
				}
			}
		}
		if _, timer := by.(core.TimerFired); timer != on {
			t.Fatalf("on %v: the takeover was sent on a %T", on, by)
		}
	}
}

func TestBuggifyHintFailSendsNoHint(t *testing.T) {
	cfg := testConfig()
	cfg.HintEvery = 1
	for _, on := range []bool{false, true} {
		c := buggified(t, env.SiteHintFail, on, cfg)
		for seq := range uint64(3) {
			if r := c.produce("w", produce(prodA, seq, 1)); r.Code != core.Committed {
				t.Fatalf("on %v: %+v", on, r)
			}
		}
		c.d.RunUntilIdle(time.Minute)
		if _, ok := c.bucket()[format.HintKey("orders.g0")]; ok == on {
			t.Fatalf("on %v: hint stored %v", on, ok)
		}
	}
}

func TestBuggifyCkptNowWritesACheckpointAtOnce(t *testing.T) {
	for _, on := range []bool{false, true} {
		c := buggified(t, env.SiteCkptNow, on, testConfig())
		if r := c.produce("w", produce(prodA, 0, 1)); r.Code != core.Committed {
			t.Fatalf("on %v: %+v", on, r)
		}
		c.d.RunUntilIdle(time.Minute)
		found := false
		for key := range c.bucket() {
			found = found || strings.Contains(key, "/ckpt/")
		}
		if found != on {
			t.Fatalf("on %v: checkpoint stored %v", on, found)
		}
	}
}

func TestBuggifyIdleProbeReadsPastTheHead(t *testing.T) {
	for _, on := range []bool{false, true} {
		c := buggified(t, env.SiteIdleProbe, on, testConfig())
		probed := false
		for _, e := range c.d.Log() {
			for _, eff := range e.Effects {
				if g, ok := eff.(core.StoreGet); ok && g.Key == format.LogKey("orders.g0", 2) {
					probed = true
				}
			}
		}
		if probed != on {
			t.Fatalf("on %v: probed %v", on, probed)
		}
	}
}
