package inspect

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// longest is the length of the longest common subsequence, by the book.
func longest(a, b []int) int {
	row := make([]int, len(b)+1)
	for i := range a {
		diag := 0
		for j := range b {
			up := row[j+1]
			if a[i] == b[j] {
				row[j+1] = diag + 1
			} else {
				row[j+1] = max(up, row[j])
			}
			diag = up
		}
	}
	return row[len(b)]
}

// The script visits every index of both sides once, in order, pairs only
// equal ones, and pairs as many as can be.
func TestAlignIsAShortestScript(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		letters := rapid.IntRange(0, rapid.IntRange(1, 6).Draw(t, "alphabet"))
		a, b := rapid.SliceOfN(letters, 0, 40).Draw(t, "a"), rapid.SliceOfN(letters, 0, 40).Draw(t, "b")
		i, j, matched := 0, 0, 0
		align(a, b, 0, 0, func(x, y int) {
			if x >= 0 {
				if x != i {
					t.Fatalf("a[%d] where a[%d] was due", x, i)
				}
				i++
			}
			if y >= 0 {
				if y != j {
					t.Fatalf("b[%d] where b[%d] was due", y, j)
				}
				j++
			}
			if x >= 0 && y >= 0 {
				if a[x] != b[y] {
					t.Fatalf("paired %d with %d", a[x], b[y])
				}
				matched++
			}
		})
		if i != len(a) || j != len(b) || matched != longest(a, b) {
			t.Fatalf("%d of %d, %d of %d, %d matched, %d possible", i, len(a), j, len(b), matched, longest(a, b))
		}
	})
}

func TestAlignCopesWithLongUnlikeInputs(t *testing.T) {
	a, b := make([]int, 8000), make([]int, 8000)
	for i := range a {
		a[i], b[i] = i, -i-1
	}
	b[7999] = 0
	matched := 0
	align(a, b, 0, 0, func(i, j int) {
		if i >= 0 && j >= 0 {
			matched++
		}
	})
	if matched != 1 {
		t.Fatalf("%d matched", matched)
	}
}

func TestGoldenDiff(t *testing.T) {
	a := timeline(t).View(Filter{})
	b := timeline(t).View(Filter{})
	for i := range b.Entries {
		b.Entries[i].At += time.Millisecond
	}
	gone := slices.IndexFunc(b.Entries, func(e Entry) bool { return e.Class == Epoch })
	b.Entries = slices.Delete(b.Entries, gone, gone+1)
	b.Entries = append(b.Entries, Entry{At: 6 * time.Second, Lane: "producer-0", Class: Ack, Text: "batch 1 is committed: orders/0 offsets 3..3, says agent-b"})
	pairs := Diff(a, b)
	if same, x, y := Count(pairs); same != len(a.Entries)-1 || x != 1 || y != 1 {
		t.Fatalf("%d %d %d", same, x, y)
	}
	if at, ok := Parted(pairs); !ok || at != 230*time.Millisecond {
		t.Fatalf("parted at %v %v", at, ok)
	}
	var out bytes.Buffer
	if err := DiffText(&out, "before", "after", pairs); err != nil {
		t.Fatal(err)
	}
	golden(t, "diff.txt", out.Bytes())
}

// Time and random IDs do not count, so a run equals itself shifted.
func TestARunDoesNotDifferFromItself(t *testing.T) {
	a, b := timeline(t), timeline(t)
	for i := range b.Entries {
		b.Entries[i].At += time.Second
		b.Entries[i].Text = uniquePart.ReplaceAllString(b.Entries[i].Text, "…ZZZZZZ")
	}
	pairs := Diff(a, b)
	if _, ok := Parted(pairs); ok {
		t.Fatal("differs")
	}
	var out bytes.Buffer
	if err := DiffText(&out, "a", "b", pairs); err != nil || !bytes.Contains(out.Bytes(), []byte("the same run")) {
		t.Fatalf("%v %s", err, out.String())
	}
}
