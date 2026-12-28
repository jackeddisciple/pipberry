package refmodel

import (
	"bytes"
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// spelled is how many differences Diff puts into words.
const spelled = 8

// Diff says how got differs from want, or nothing if it does not. A run's
// trace holds these words, so they may depend on the two states alone.
func Diff(want, got State) string {
	var d differences
	d.text("cluster", want.Cluster, got.Cluster)
	d.text("group", want.CG, got.CG)
	field(&d, "head", want.Head, got.Head)
	if want.HeadHash != got.HeadHash {
		d.add("head hash %x, not %x", got.HeadHash[:8], want.HeadHash[:8])
	}
	field(&d, "epoch", want.Epoch, got.Epoch)
	d.text("owner", want.Owner, got.Owner)
	field(&d, "sealed", want.Sealed, got.Sealed)
	d.text("successor", want.Successor, got.Successor)
	inOrder(&d, want.Partitions, got.Partitions, PartitionState.compare, PartitionState.name, func(want, got PartitionState) {
		if want != got {
			field(&d, want.name()+" next offset", want.NextOffset, got.NextOffset)
			field(&d, want.name()+" log start", want.LogStart, got.LogStart)
		}
	})
	inOrder(&d, want.Producers, got.Producers, ProducerState.compare, ProducerState.name, func(want, got ProducerState) {
		if want.LastSeq == got.LastSeq && want.LastWriteMs == got.LastWriteMs && slices.Equal(want.Recent, got.Recent) {
			return
		}
		field(&d, want.name()+" last seq", want.LastSeq, got.LastSeq)
		field(&d, want.name()+" last write", want.LastWriteMs, got.LastWriteMs)
		if !slices.Equal(want.Recent, got.Recent) {
			d.add("%s recent batches %v, not %v", want.name(), got.Recent, want.Recent)
		}
	})
	if n := len(d) - spelled; n > 0 {
		d = append(d[:spelled], fmt.Sprintf("and %d more", n))
	}
	return strings.Join(d, "; ")
}

type differences []string

func (d *differences) add(format string, args ...any) { *d = append(*d, fmt.Sprintf(format, args...)) }

func (d *differences) text(name, want, got string) {
	if want != got {
		d.add("%s %q, not %q", name, got, want)
	}
}

func field[T comparable](d *differences, name string, want, got T) {
	if want != got {
		d.add("%s %v, not %v", name, got, want)
	}
}

// inOrder walks two sorted lists and hands both sides of what is in each to same.
func inOrder[T any](d *differences, want, got []T, compare func(a, b T) int, name func(T) string, same func(want, got T)) {
	for len(want) > 0 || len(got) > 0 {
		side := 0
		switch {
		case len(got) == 0:
			side = -1
		case len(want) == 0:
			side = 1
		default:
			side = compare(want[0], got[0])
		}
		switch {
		case side < 0:
			d.add("%s is missing", name(want[0]))
			want = want[1:]
		case side > 0:
			d.add("%s is not in the log", name(got[0]))
			got = got[1:]
		default:
			same(want[0], got[0])
			want, got = want[1:], got[1:]
		}
	}
}

func (p PartitionState) name() string { return fmt.Sprintf("%s/%d", p.Topic, p.Partition) }

func (p PartitionState) compare(q PartitionState) int {
	return cmp.Or(cmp.Compare(p.Topic, q.Topic), cmp.Compare(p.Partition, q.Partition))
}

func (p ProducerState) name() string {
	return fmt.Sprintf("producer %s of %s/%d", p.ID, p.Topic, p.Partition)
}

func (p ProducerState) compare(q ProducerState) int {
	return cmp.Or(cmp.Compare(p.Topic, q.Topic), cmp.Compare(p.Partition, q.Partition), bytes.Compare(p.ID[:], q.ID[:]))
}

func (b Batch) String() string { return fmt.Sprintf("seq %d at %d..%d", b.Seq, b.First, b.Last) }
