package verifier

import (
	"strings"
	"testing"
)

func TestChecksAreCompleteAndInOrder(t *testing.T) {
	list := Checks()
	if len(list) != 22 {
		t.Fatalf("%d checks", len(list))
	}
	for i, c := range list {
		if i > 0 && list[i-1].Code >= c.Code {
			t.Errorf("%s follows %s", c.Code, list[i-1].Code)
		}
		if got := consequence(c.Code, "orders.g0", 7); got == "" || strings.Contains(got, "%") {
			t.Errorf("%s: consequence %q", c.Code, got)
		}
		if c.About == "" || c.Severity == "" {
			t.Errorf("%s says nothing", c.Code)
		}
	}
}

func TestFindingsAreCountedAndCapped(t *testing.T) {
	f := newFindings(func(string) {})
	for gen := uint64(100); gen > 0; gen-- {
		f.add(Finding{Code: HashLink, CG: "a", Gen: gen})
	}
	f.add(Finding{Code: UnknownKey, Keys: []string{"x"}})
	f.add(Finding{Code: ConsumerOffsets, Severity: Warning})
	f.add(Finding{Code: HashLink, CG: "b", Gen: 1})
	list := f.sorted()
	if len(list) != perScope+3 || f.counts[Error] != 101 || f.counts[Warning] != 2 {
		t.Fatalf("%d listed, counts %v", len(list), f.counts)
	}
	if list[0].Gen != 81 || list[perScope].CG != "b" || list[perScope+1].Code != ConsumerOffsets || list[perScope+2].Severity != Warning {
		t.Errorf("order: %+v", list)
	}
	if want := "Group a is untrusted from generation 81 onward"; list[0].Consequence != want {
		t.Errorf("consequence %q", list[0].Consequence)
	}
}

func TestTheDefaultRulesAreTheDocumentedOnes(t *testing.T) {
	if defaultRules != (rules{window: 5, expiryMs: 604_800_000}) {
		t.Errorf("%+v", defaultRules)
	}
}
