package sim

import (
	"strings"
	"testing"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/coretest"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

func adminWorld(seed uint64) Config {
	return Config{
		Seed: seed, Agents: agentNames(2), Writer: SimWriter(), Producers: 2,
		Admin: AdminConfig{Every: [2]time.Duration{300 * time.Millisecond, 2 * time.Second}, Topics: 3},
		Store: StoreConfig{Faults: StoreFaults{Rules: []StoreRule{
			{Kind: LostReply, P: Percent(10), Match: "topics/"},
			{Kind: DelayedApply, P: Percent(5), Op: store.OpPut, Match: "topics/"},
		}}},
		Chaos: Disruption{Crash: 80, Takeover: 20, Every: [2]time.Duration{time.Second, 3 * time.Second}, Down: [2]time.Duration{100 * time.Millisecond, 2 * time.Second}}.schedule,
		Keep:  true,
	}
}

// The admin creates, grows and alters topics through agents that crash,
// over a catalog whose writes get lost and land late. Every new partition
// opens and takes writes, and each topic's chain ends where the admin was
// told it did.
func TestAdminCreatesGrowsAndAltersTopicsMidRun(t *testing.T) {
	ops := map[string]int{}
	newAcks := 0
	for seed := range seeds(t, 60) {
		w := NewWorld(adminWorld(seed))
		r := w.Run()
		if !r.OK() {
			t.Fatalf("seed %d: %v", seed, r.Violations)
		}
		for _, op := range []string{"topics.Create", "topics.Alter"} {
			ops[op] += strings.Count(r.Trace, "admin.send op="+op)
		}
		for _, a := range w.acks {
			if strings.HasPrefix(a.Ref.Topic, "events-") {
				newAcks++
			}
		}
		b := coretest.Bucket(w.Store().Memory().Snapshot())
		for _, tp := range w.admin.liveTopics() {
			for p := range tp.Partitions {
				if _, ok := b[format.LogKey(tp.group(p), 1)]; !ok {
					t.Fatalf("seed %d: %s/%d has no genesis", seed, tp.Name, p)
				}
			}
		}
	}
	if ops["topics.Create"] == 0 || ops["topics.Alter"] == 0 || newAcks == 0 {
		t.Fatalf("ops %v, %d batches acked on new topics", ops, newAcks)
	}
}

func checkedAdmin(t *testing.T) (*World, coretest.Bucket, *adminTopic) {
	t.Helper()
	for seed := range uint64(50) {
		cfg := adminWorld(seed)
		cfg.Store, cfg.Chaos, cfg.Keep = StoreConfig{}, nil, false
		w := NewWorld(cfg)
		if r := w.Run(); !r.OK() {
			t.Fatal(r.Violations)
		}
		b := coretest.Bucket(w.Store().Memory().Snapshot())
		for _, tp := range w.admin.topics {
			if _, ok := b[format.TopicRevisionKey(tp.name, 2)]; ok && tp.created {
				return w, b, tp
			}
		}
	}
	t.Fatal("no topic was altered")
	return nil, nil, nil
}

func TestCheckCatchesTopicChainsThatDisagreeWithTheAdmin(t *testing.T) {
	for name, damage := range map[string]func(coretest.Bucket, *adminTopic){
		"a revision gone": func(b coretest.Bucket, tp *adminTopic) {
			delete(b, format.TopicRevisionKey(tp.name, 2))
		},
		"garbled": func(b coretest.Bucket, tp *adminTopic) { b[format.TopicRevisionKey(tp.name, 1)] = []byte("{") },
		"misnumbered": func(b coretest.Bucket, tp *adminTopic) {
			b[format.TopicRevisionKey(tp.name, 1)] = b[format.TopicRevisionKey(tp.name, 2)]
		},
		"a lost create": func(b coretest.Bucket, tp *adminTopic) {
			for k := range b {
				if strings.HasPrefix(k, "topics/"+tp.name+"/") {
					delete(b, k)
				}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			w, b, tp := checkedAdmin(t)
			if v := w.check(b); len(v) != 0 {
				t.Fatalf("clean: %v", v)
			}
			damage(b, tp)
			caught(t, w.check(b), "TOPIC")
		})
	}
}

// Agents learn topics they were not configured with from their catalog,
// and answer TOPIC_NOT_FOUND for one that does not exist.
func TestAgentsResolveTopicsThroughTheirCatalog(t *testing.T) {
	cfg := adminWorld(1)
	cfg.Store, cfg.Chaos = StoreConfig{}, nil
	w := NewWorld(cfg)
	var got []core.Code
	w.During(time.Second, func() {
		w.call("probe", "agent-b", writer.Produce{Topic: "nope", Partition: 0, Producer: format.UUID{1}, Records: []format.Record{{Value: []byte("x")}}}, func(_ uint64, _ string, body any) {
			got = append(got, body.(writer.Result).Code)
		}, func(uint64) {})
	})
	if r := w.Run(); !r.OK() {
		t.Fatal(r.Violations)
	}
	if len(got) != 1 || got[0] != core.TopicNotFound {
		t.Fatalf("got %v", got)
	}
}

func TestSpecTurnsTheAdminOn(t *testing.T) {
	withAdmin := func(admin string) string {
		return strings.Replace(minimal, "  think: [0s, 20ms]\n", "  think: [0s, 20ms]\n  admin: "+admin+"\n", 1)
	}
	sp := mustSpec(t, withAdmin("{every: [1s, 2s], topics: [1, 2], partitions: [1, 3], grow: 1, batches: [2, 4]}"))
	cfg := sp.Build(5)
	if !cfg.Admin.On() || cfg.Admin.Topics < 1 || cfg.Admin.Topics > 2 || cfg.Admin.Grow != [2]int{1, 1} {
		t.Fatalf("%+v", cfg.Admin)
	}
	if _, err := ParseSpec([]byte(withAdmin("{every: 0s, topics: 1}"))); err == nil || !strings.Contains(err.Error(), "admin every must be positive") {
		t.Fatal(err)
	}
}
