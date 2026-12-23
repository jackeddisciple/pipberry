package format

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"
)

func TestKeys(t *testing.T) {
	tests := map[string]string{
		LogKey("orders.g03", 1843):            "cg/orders.g03/log/00000000000000001843.json",
		LogKey("g", math.MaxUint64):           "cg/g/log/18446744073709551615.json",
		CheckpointKey("orders.g03", 1843):     "cg/orders.g03/ckpt/99999999999999998156.json",
		CheckpointKey("g", 0):                 "cg/g/ckpt/99999999999999999999.json",
		HintKey("orders.g03"):                 "cg/orders.g03/hint.json",
		AgentKey("agent-b"):                   "agents/agent-b.json",
		ClusterKey():                          "cluster.json",
		TopicRevisionKey("orders", 1):         "topics/orders/rev-0000000001.json",
		OffsetKey("billing", "orders", 3, 12): "groups/billing/orders/3/log/00000000000000000012.json",
		SegmentKey(1762245304512, "agent-b", 8, "01JC2Q7Y000000000000000000"): "seg/2025/11/04/08/agent-b-8-01JC2Q7Y000000000000000000.seg",
	}
	for got, want := range tests {
		if got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
}

func TestGenKeysRoundTripAndOrder(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		cg := rapid.StringMatching(`[a-z0-9._-]{1,20}`).Filter(func(s string) bool { return ValidateID(s) == nil }).Draw(t, "cg")
		a := rapid.Uint64().Draw(t, "a")
		b := rapid.Uint64().Draw(t, "b")
		for _, g := range []uint64{a, b} {
			if c, gen, err := ParseLogKey(LogKey(cg, g)); err != nil || c != cg || gen != g {
				t.Fatalf("log key round trip %d: %s %d %v", g, c, gen, err)
			}
			if c, gen, err := ParseCheckpointKey(CheckpointKey(cg, g)); err != nil || c != cg || gen != g {
				t.Fatalf("ckpt key round trip %d: %s %d %v", g, c, gen, err)
			}
		}
		if a < b {
			if LogKey(cg, a) >= LogKey(cg, b) {
				t.Fatalf("log keys out of order for %d < %d", a, b)
			}
			if CheckpointKey(cg, a) <= CheckpointKey(cg, b) {
				t.Fatalf("checkpoint keys must sort newest first for %d < %d", a, b)
			}
		}
	})
}

func TestParseGenKeyRejects(t *testing.T) {
	for _, k := range []string{
		"", "cg/g/log/1.json", "cg/g/log/0000000000000000000x.json", "cg/g/log/00000000000000000001.jsn",
		"cg/a/b/log/00000000000000000001.json", "xx/g/log/00000000000000000001.json",
		"cg/g/log/99999999999999999999.json", "cg/g/ckpt/00000000000000000001.json",
	} {
		if _, _, err := ParseLogKey(k); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("ParseLogKey(%q) = %v", k, err)
		}
	}
	if _, _, err := ParseCheckpointKey("cg/g/ckpt/00000000000000000000.json"); !errors.Is(err, ErrInvalidKey) {
		t.Errorf("checkpoint key above uint64 accepted: %v", err)
	}
}

func TestSegmentKeyRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		ms := rapid.Int64Range(0, 253402300799999).Draw(t, "ms")
		agent := rapid.StringMatching(`[a-z][a-z0-9-]{0,15}`).Draw(t, "agent")
		epoch := rapid.Uint64().Draw(t, "epoch")
		var e [10]byte
		copy(e[:], rapid.SliceOfN(rapid.Byte(), 10, 10).Draw(t, "e"))
		ulid := NewULID(uint64(ms), e)
		got, err := ParseSegmentKey(SegmentKey(ms, agent, epoch, ulid))
		if err != nil {
			t.Fatal(err)
		}
		want := SegmentName{Hour: time.UnixMilli(ms).UTC().Truncate(time.Hour), Agent: agent, Epoch: epoch, ULID: ulid}
		if !got.Hour.Equal(want.Hour) || got.Agent != want.Agent || got.Epoch != want.Epoch || got.ULID != want.ULID {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	})
}

func TestParseSegmentKeyRejects(t *testing.T) {
	const u = "01JC2Q7Y000000000000000000"
	for _, k := range []string{
		"", "seg/2025/11/04/08/a-8-" + u, "seg/2025/13/04/08/a-8-" + u + ".seg", "seg/2025/11/04/08/a-x-" + u + ".seg",
		"seg/2025/11/04/08/a-08-" + u + ".seg", "seg/2025/11/04/08/-8-" + u + ".seg", "seg/2025/11/04/08/a-8-short.seg",
		"seg/2025/11/04/a-8-" + u + ".seg", "seg/2025/11/04/08/a/b-8-" + u + ".seg",
	} {
		if _, err := ParseSegmentKey(k); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("ParseSegmentKey(%q) = %v", k, err)
		}
	}
}

func FuzzParseKeys(f *testing.F) {
	f.Add(LogKey("orders.g03", 1843))
	f.Add(CheckpointKey("orders.g03", 1843))
	f.Add(SegmentKey(1762245304512, "agent-b", 8, "01JC2Q7Y000000000000000000"))
	f.Fuzz(func(t *testing.T, key string) {
		if cg, gen, err := ParseLogKey(key); err == nil && LogKey(cg, gen) != key {
			t.Fatalf("log key %q reparses as %q", key, LogKey(cg, gen))
		}
		if cg, gen, err := ParseCheckpointKey(key); err == nil && CheckpointKey(cg, gen) != key {
			t.Fatalf("checkpoint key %q reparses as %q", key, CheckpointKey(cg, gen))
		}
		if id, err := ParseAgentKey(key); err == nil && AgentKey(id) != key {
			t.Fatalf("agent key %q reparses as %q", key, AgentKey(id))
		}
		if s, err := ParseSegmentKey(key); err == nil {
			again := SegmentKey(s.Hour.UnixMilli(), s.Agent, s.Epoch, s.ULID)
			if again != key {
				t.Fatalf("segment key %q reparses as %q", key, again)
			}
		}
	})
}

// MinIO drops keys from LIST when one key is also another's directory ("p"
// beside "p/a"). No two keys in the layout may ever form such a pair.
func TestNoKeyIsAnotherKeysDirectory(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		name := rapid.StringMatching(`[a-z][a-z0-9._-]{0,12}`)
		gen := rapid.Uint64Range(0, math.MaxUint64)
		var keys []string
		for range 30 {
			cg, topic := name.Draw(t, "cg"), name.Draw(t, "topic")
			keys = append(keys,
				ClusterKey(), HintKey(cg), AgentKey(name.Draw(t, "agent")),
				TopicRevisionKey(topic, gen.Draw(t, "rev")), LogKey(cg, gen.Draw(t, "gen")),
				CheckpointKey(cg, gen.Draw(t, "ckpt")), OffsetKey(name.Draw(t, "group"), topic, rapid.Uint32().Draw(t, "p"), gen.Draw(t, "off")),
				SegmentKey(rapid.Int64Range(0, 4e12).Draw(t, "ms"), name.Draw(t, "seg-agent"), gen.Draw(t, "epoch"), NewULID(rapid.Uint64Range(0, 1<<48-1).Draw(t, "ulid-ms"), [10]byte{})),
			)
		}
		for _, k := range keys {
			for _, other := range keys {
				if strings.HasPrefix(other, k+"/") {
					t.Fatalf("%q is the directory of %q", k, other)
				}
			}
		}
	})
}

func TestOwnKeysAreTheLogsAlone(t *testing.T) {
	for _, k := range []string{ClusterKey(), HintKey("orders.g0"), AgentKey("agent-a"), TopicRevisionKey("orders", 1), LogKey("orders.g0", 1), CheckpointKey("orders.g0", 1), SegmentKey(0, "agent-a", 1, NewULID(0, [10]byte{}))} {
		if !OwnKey(k) {
			t.Errorf("%s is the log's", k)
		}
	}
	for _, k := range []string{"", "seg", "segments/a", "backup/seg/a", "cluster.json/x", "cluster"} {
		if OwnKey(k) {
			t.Errorf("%q is not the log's", k)
		}
	}
}
