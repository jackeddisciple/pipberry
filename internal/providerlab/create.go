package providerlab

import (
	"context"
	"fmt"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
)

// races is how many keys are fought over at the same time.
const races = 4

var createRace = Suite{
	ID: "PL-01", Name: "create-if-absent race", Criterion: "exactly one winner per trial",
	Project: func(p Params) store.Usage {
		return store.Usage{Put: uint64(p.Trials * p.Writers), Get: uint64(p.Trials)}
	},
	run: func(t *trial) {
		clients := t.clients(t.p.Writers)
		t.each(t.p.Trials, races, func(i int) {
			key := fmt.Sprintf("race/%06d.json", i)
			t.judge(key, t.contest(clients, func(w int) store.PutRequest {
				return store.PutRequest{Key: key, Body: body("PL-01", i, w)}
			}), clients[i%len(clients)])
		})
		t.count("writers", t.p.Writers)
	},
}

func (t *trial) clients(n int) []Client {
	out := make([]Client, n)
	for i := range out {
		out[i] = t.client(ClientConfig{})
	}
	return out
}

type entry struct {
	body []byte
	won  bool
}

// contest has every client send its request at once.
func (t *trial) contest(clients []Client, req func(w int) store.PutRequest) []entry {
	out := make([]entry, len(clients))
	t.race(len(clients), func(w int) {
		q := req(w)
		r := t.put(clients[w], q)
		if r.Outcome != store.OK && r.Outcome != store.PreconditionFailed {
			t.stop("put %s: %v", q.Key, r)
		}
		out[w] = entry{body: q.Body, won: r.Outcome == store.OK}
	})
	return out
}

// judge wants one winner whose bytes the key holds.
func (t *trial) judge(key string, entries []entry, reader Client) {
	t.tried()
	var won []int
	for w, e := range entries {
		if e.won {
			won = append(won, w)
		}
	}
	got := t.get(reader, key)
	switch {
	case len(won) > 1:
		t.count("multiple_winners", 1)
		t.violated("%s: writers %v were all told they created it", key, won)
	case len(won) == 0:
		t.violated("%s: nobody won", key)
	case got.Outcome != store.OK:
		t.violated("%s: writer %d won, and the key is missing", key, won[0])
	case string(got.Body) != string(entries[won[0]].body):
		t.violated("%s: writer %d won, and the key holds %q", key, won[0], got.Body)
	}
}

// Replicas go away once, all attempts are made, and only then do they come
// back, since taking down a real cluster is slow.
// belowQuorumFor is how long a create may take while replicas are gone.
// MinIO sends no answer at all, however long one waits.
const belowQuorumFor = 3 * time.Second

var createUnderQuorumLoss = Suite{
	ID: "PL-01Q", Name: "create-if-absent under quorum loss", Criterion: "no create over a present key, at most one winner per race",
	Project: func(p Params) store.Usage {
		n := uint64(p.part(20))
		return store.Usage{Put: n*(2+uint64(p.Writers)) + 1, Get: 2 * n}
	},
	Skip: func(tgt Target, _ Params) string {
		if tgt.Degrade == nil {
			return "replicas cannot be taken away from this store"
		}
		return ""
	},
	run: func(t *trial) {
		clients := make([]Client, t.p.Writers)
		for i := range clients {
			clients[i] = t.client(ClientConfig{Timeout: belowQuorumFor})
		}
		n := t.p.part(20)
		held, open := func(i int) string { return fmt.Sprintf("held/%04d.json", i) }, func(i int) string { return fmt.Sprintf("open/%04d.json", i) }
		t.each(n, 8, func(i int) { t.mustPut(clients[0], store.PutRequest{Key: held(i), Body: body("PL-01Q", i, 99)}) })

		heal := func() {
			ctx, cancel := context.WithTimeout(context.WithoutCancel(t.ctx), 2*time.Minute)
			defer cancel()
			if err := t.tgt.Degrade(ctx, false); err != nil {
				t.stop("bringing the replicas back: %v", err)
			}
		}
		if err := t.tgt.Degrade(t.ctx, true); err != nil {
			heal()
			t.stop("taking replicas away: %v", err)
		}
		over := make([]store.Result, n)
		raced := make([][]store.Result, n)
		func() {
			defer heal()
			t.each(n, 16, func(i int) {
				over[i] = clients[0].Put(t.ctx, store.PutRequest{Key: held(i), Body: body("PL-01Q", i, 0)})
				raced[i] = make([]store.Result, len(clients))
				t.race(len(clients), func(w int) {
					raced[i][w] = clients[w].Put(t.ctx, store.PutRequest{Key: open(i), Body: body("PL-01Q", i, w)})
				})
			})
		}()
		t.settleAfterLoss(clients[0])
		said := map[string]int{}
		for i := range n {
			t.tried()
			t.count("over_"+over[i].Outcome.String(), 1)
			for _, r := range append(raced[i], over[i]) {
				said[belowQuorum(r)]++
			}
			if over[i].Outcome == store.OK {
				t.violated("%s: created over a present key", held(i))
			}
			if got := t.get(clients[0], held(i)); string(got.Body) != string(body("PL-01Q", i, 99)) {
				t.violated("%s: holds %q after the loss", held(i), got.Body)
			}
			won := -1
			for w, r := range raced[i] {
				t.count("race_"+r.Outcome.String(), 1)
				if r.Outcome != store.OK {
					continue
				}
				if won >= 0 {
					t.count("multiple_winners", 1)
					t.violated("%s: writers %d and %d were both told they created it", open(i), won, w)
				}
				won = w
			}
			if got := t.get(clients[0], open(i)); won >= 0 && string(got.Body) != string(body("PL-01Q", i, won)) {
				t.violated("%s: writer %d won, and the key holds %q", open(i), won, got.Body)
			}
		}
		t.fact("creates_below_quorum", "%d accepted, %d refused, %d without an answer after %v", said["accepted"], said["refused"], said["silent"], belowQuorumFor)
	},
}

// settleAfterLoss waits until the store takes writes again.
func (t *trial) settleAfterLoss(s Client) {
	for end := time.Now().Add(time.Minute); ; {
		r := s.Put(t.ctx, store.PutRequest{Key: "healed", Cond: store.Unconditional()})
		if r.Outcome == store.OK {
			return
		}
		if time.Now().After(end) || t.ctx.Err() != nil {
			t.stop("the store did not recover: %v", r)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

var createExisting = Suite{
	ID: "PL-02", Name: "create over an existing key", Criterion: "412 every time, content unchanged",
	Project: func(p Params) store.Usage {
		n := uint64(p.part(5))
		return store.Usage{Put: 2 * n, Get: n}
	},
	run: func(t *trial) {
		a, b := t.client(ClientConfig{}), t.client(ClientConfig{})
		t.each(t.p.part(5), 4, func(i int) {
			key := fmt.Sprintf("present/%06d.json", i)
			first := body("PL-02", i, 0)
			t.mustPut(a, store.PutRequest{Key: key, Body: first})
			r := t.put(b, store.PutRequest{Key: key, Body: body("PL-02", i, 1)})
			t.tried()
			if r.Outcome != store.PreconditionFailed {
				t.violated("%s: %v instead of precondition_failed", key, r)
			}
			if got := t.get(b, key); string(got.Body) != string(first) {
				t.violated("%s: a refused create changed it to %q", key, got.Body)
			}
		})
	},
}

var ifMatchRace = Suite{
	ID: "PL-03", Name: "If-Match race", Criterion: "exactly one winner per trial",
	Project: func(p Params) store.Usage {
		return store.Usage{Put: uint64(p.Trials * (p.Writers + 1)), Get: uint64(p.Trials)}
	},
	run: func(t *trial) {
		clients := t.clients(t.p.Writers)
		t.each(t.p.Trials, races, func(i int) {
			key := fmt.Sprintf("swap/%06d.json", i)
			from := t.mustPut(clients[0], store.PutRequest{Key: key, Body: body("PL-03", i, 99)}).ETag
			t.judge(key, t.contest(clients, func(w int) store.PutRequest {
				return store.PutRequest{Key: key, Body: body("PL-03", i, w), Cond: store.IfMatch(from)}
			}), clients[i%len(clients)])
		})
		t.count("writers", t.p.Writers)
	},
}

func belowQuorum(r store.Result) string {
	switch {
	case r.Outcome == store.OK:
		return "accepted"
	case r.Status == 0:
		return "silent"
	default:
		return "refused"
	}
}
