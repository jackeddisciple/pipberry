package pipberry

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"testing"
)

// Records of one key stay in order only if every SDK sends the key to the same
// partition.
func TestKeysGoWhereEverySDKSendsThem(t *testing.T) {
	raw, err := os.ReadFile("../conformance/keys.json")
	if err != nil {
		t.Fatal(err)
	}
	var keys []struct {
		Key        string            `json:"key_hex"`
		Partitions map[uint32]uint32 `json:"partition_of"`
	}
	if err := json.Unmarshal(raw, &keys); err != nil || len(keys) < 8 {
		t.Fatalf("%d keys, %v", len(keys), err)
	}
	for _, k := range keys {
		key, err := hex.DecodeString(k.Key)
		if err != nil || len(k.Partitions) < 5 {
			t.Fatalf("%q: %d counts, %v", k.Key, len(k.Partitions), err)
		}
		for n, want := range k.Partitions {
			if got := PartitionFor(key, n, new(uint32)); got != want {
				t.Errorf("key %x goes to %d of %d, want %d", key, got, n, want)
			}
		}
	}
}
