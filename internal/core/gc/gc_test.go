package gc

import (
	"testing"

	"github.com/jackeddisciple/pipberry/internal/format"
)

func TestAnOrphanIsCollectibleOnlyOnceEveryIntentSlotIsFilled(t *testing.T) {
	h := format.SegmentHeader{Intents: []format.Intent{{CG: "orders.g0", Gen: 4}, {CG: "orders.g0", Gen: 5}}}
	filled := map[format.Intent]bool{}
	has := func(in format.Intent) bool { return filled[in] }
	if SlotsFilled(h, has) {
		t.Fatal("open slots, yet collectible")
	}
	filled[format.Intent{CG: "orders.g0", Gen: 4}] = true
	if SlotsFilled(h, has) {
		t.Fatal("slot 5 is still open: a delayed commit may land there")
	}
	filled[format.Intent{CG: "orders.g0", Gen: 5}] = true
	if !SlotsFilled(h, has) {
		t.Fatal("every intent slot holds a record")
	}
	if SlotsFilled(format.SegmentHeader{}, has) {
		t.Fatal("a header with no intents proves nothing")
	}
}
