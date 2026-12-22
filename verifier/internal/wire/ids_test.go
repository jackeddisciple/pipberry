package wire

import (
	"strings"
	"testing"
)

func TestIDs(t *testing.T) {
	for id, want := range map[string]bool{
		"orders": true, "a": true, "a.b_c-D9": true, strings.Repeat("x", 249): true,
		"": false, ".": false, "..": false, "a/b": false, "a b": false, "é": false, strings.Repeat("x", 250): false,
	} {
		if got := validID(id); got != want {
			t.Errorf("validID(%q) = %v", id, got)
		}
	}
}

func TestULIDs(t *testing.T) {
	for id, want := range map[string]bool{
		"01KC5BA700ZW00000000000000": true, "7ZZZZZZZZZZZZZZZZZZZZZZZZZ": true,
		"8ZZZZZZZZZZZZZZZZZZZZZZZZZ": false, "01KC5BA700ZW0000000000000": false, "01KC5BA700ZW0000000000000U": false, "01kc5ba700zw00000000000000": false,
	} {
		if got := validULID(id); got != want {
			t.Errorf("validULID(%q) = %v", id, got)
		}
	}
}

func TestUUIDs(t *testing.T) {
	const text = "0192f3a1-7c2e-7b44-9a1d-5f0c2b8e6d31"
	u, ok := parseUUID(text)
	if !ok || u.String() != text || u[0] != 0x01 || u[15] != 0x31 {
		t.Fatalf("%v %v", u, ok)
	}
	for _, bad := range []string{"", strings.ToUpper(text), text[:35], text + "0", "0192f3a1x7c2e-7b44-9a1d-5f0c2b8e6d31", "00000000-0000-0000-0000-000000000000"} {
		if _, ok := parseUUID(bad); ok {
			t.Errorf("%q was accepted", bad)
		}
	}
}

func TestKeysRoundTrip(t *testing.T) {
	for key, want := range map[string]Key{
		"cluster.json":                                               {Kind: ClusterKey},
		"topics/orders/rev-0000000002.json":                          {Kind: TopicKey, Topic: "orders", Gen: 2},
		"cg/orders.g0/log/00000000000000001843.json":                 {Kind: CommitKey, CG: "orders.g0", Gen: 1843},
		"cg/orders.g0/log/18446744073709551615.json":                 {Kind: CommitKey, CG: "orders.g0", Gen: 1<<64 - 1},
		"cg/orders.g0/ckpt/99999999999999998156.json":                {Kind: CheckpointKey, CG: "orders.g0", Gen: 1843},
		"cg/orders.g0/hint.json":                                     {Kind: HintKey, CG: "orders.g0"},
		"groups/billing/orders/7/log/00000000000000000002.json":      {Kind: OffsetKey, Group: "billing", Topic: "orders", Partition: 7, Gen: 2},
		"agents/agent-c.json":                                        {Kind: HeartbeatKey, Agent: "agent-c"},
		"seg/2025/12/11/00/agent-a-1-01KC5BA700ZW00000000000000.seg": {Kind: SegmentKey, Agent: "agent-a", Gen: 1},
	} {
		got := ParseKey(key)
		if got != want {
			t.Errorf("ParseKey(%s) = %+v", key, got)
		}
		if want.Kind != SegmentKey && got.String() != key {
			t.Errorf("%+v is written %s, not %s", got, got, key)
		}
	}
}

func TestStrayKeysAreUnknown(t *testing.T) {
	for _, key := range []string{
		"", "readme.txt", "cluster.json/x", "cg", "cg/orders.g0", "cg/orders.g0/", "cg/orders.g0/log/", "cg/orders.g0/log/1.json",
		"cg/orders.g0/log/00000000000000000000.json", "cg/orders.g0/log/99999999999999999999.json", "cg/orders.g0/log/00000000000000000001.json.bak",
		"cg/orders.g0/log/0000000000000000000a.json", "cg/orders.g0/ckpt/99999999999999999999.json", "cg/orders.g0/ckpt/00000000000000000001.json",
		"cg/a b/log/00000000000000000001.json", "cg/orders.g0/tmp/00000000000000000001.json", "cg/orders.g0/hint.json.old",
		"topics/orders/rev-2.json", "topics/orders/rev-0000000000.json", "topics/orders/0000000001.json",
		"groups/billing/orders/x/log/00000000000000000001.json", "groups/billing/orders/07/log/00000000000000000001.json", "groups/billing/orders/0/00000000000000000001.json",
		"agents/agent c.json", "agents/agent-c", "agents/x/y.json",
		"seg/2025/12/11/agent-a-1-01KC5BA700ZW00000000000000.seg", "seg/2025/13/11/00/agent-a-1-01KC5BA700ZW00000000000000.seg", "seg/2025/12/11/24/agent-a-1-01KC5BA700ZW00000000000000.seg",
		"seg/2025/12/11/00/agent-a-01-01KC5BA700ZW00000000000000.seg", "seg/2025/12/11/00/agent-a-01KC5BA700ZW00000000000000.seg", "seg/2025/12/11/00/-1-01KC5BA700ZW00000000000000.seg",
		"seg/2025/12/11/00/agent-a-1-01KC5BA700ZW0000000000000.seg", "seg/2025/12/11/00/agent-a-1-01KC5BA700ZW00000000000000",
	} {
		if got := ParseKey(key); got.Kind != UnknownKey {
			t.Errorf("ParseKey(%q) = %+v", key, got)
		}
	}
}

func FuzzParseKey(f *testing.F) {
	f.Add("cg/orders.g0/log/00000000000000001843.json")
	f.Add("groups/billing/orders/7/log/00000000000000000002.json")
	f.Add("cg/orders.g0/ckpt/99999999999999998156.json")
	f.Fuzz(func(t *testing.T, s string) {
		if k := ParseKey(s); k.Kind != UnknownKey && k.Kind != SegmentKey && k.String() != s {
			t.Fatalf("%q parses as %+v, which is written %q", s, k, k)
		}
	})
}

func TestSegmentsKnowWhenTheyWereMade(t *testing.T) {
	if got := SegmentCreated(goldenSegment); got != 1765411200000 {
		t.Errorf("got %d", got)
	}
}
