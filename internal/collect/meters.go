package collect

import (
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/gc"
	"github.com/jackeddisciple/pipberry/internal/metrics"
)

// Outcome is what came of one collection. Logs is nil in a cluster that keeps
// its logs whole, Uploads if the store lists none.
type Outcome struct {
	Segments gc.Report
	Logs     *gc.PruneReport
	Uploads  *UploadReport
}

// Clean reports whether the run got to its end and deleted all it wanted to.
func (o Outcome) Clean() bool {
	return o.Segments.Code == core.OK && o.Segments.Failed == 0 &&
		(o.Logs == nil || o.Logs.Code == core.OK && o.Logs.Failed == 0) && (o.Uploads == nil || o.Uploads.Failed == 0)
}

const (
	goneOrphan  = "orphan"
	goneTrimmed = "trimmed"
	gonePruned  = "pruned"
	goneUpload  = "upload"

	leftCollectable = "collectable"
	leftOpen        = "open_slot"
	leftUnreadable  = "unreadable"
)

// Meters are the metrics of a collector that keeps running.
type Meters struct {
	mu         sync.Mutex
	bytes      map[string]uint64
	objects    map[string]uint64
	left       map[string]uint64
	ok, failed uint64
	last       time.Time
	orphans    uint64 // deleted in this run
}

func NewMeters() *Meters {
	return &Meters{bytes: map[string]uint64{}, objects: map[string]uint64{}}
}

// Verdict takes what a run says of one segment.
func (m *Meters) Verdict(v gc.Verdict) {
	if !v.Why.Goes() || v.Failed || v.DryRun {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	class := goneTrimmed
	if v.Why == gc.Orphan {
		class = goneOrphan
		m.orphans++
	}
	m.bytes[class] += uint64(v.Bytes)
	m.objects[class]++
}

// Ran takes the outcome of a run once it is over.
func (m *Meters) Ran(o Outcome, now time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if o.Logs != nil {
		m.objects[gonePruned] += o.Logs.Deleted
	}
	if o.Uploads != nil {
		m.objects[goneUpload] += o.Uploads.Aborted
	}
	if o.Segments.Code == core.OK {
		m.left = map[string]uint64{
			leftCollectable: o.Segments.Orphans.Segments - min(m.orphans, o.Segments.Orphans.Segments),
			leftOpen:        o.Segments.Open.Segments, leftUnreadable: o.Segments.Unreadable.Segments,
		}
	}
	m.orphans = 0
	if o.Clean() {
		m.ok++
		m.last = now
	} else {
		m.failed++
	}
}

func (m *Meters) Metrics(w *metrics.Writer) {
	m.mu.Lock()
	defer m.mu.Unlock()
	const left, size, objects, runs, last = "pipberry_orphan_segments", "pipberry_gc_deleted_bytes_total", "pipberry_gc_deleted_objects_total", "pipberry_gc_runs_total", "pipberry_gc_last_success_timestamp_seconds"
	if m.left != nil {
		w.Gauge(left, "Segments without a commit that the last run left behind, but for those younger than its grace.")
		for _, class := range []string{leftCollectable, leftOpen, leftUnreadable} {
			w.Sample(left, float64(m.left[class]), "class", class)
		}
	}
	w.Counter(size, "Size of the segments that were deleted.")
	for _, class := range []string{goneOrphan, goneTrimmed} {
		w.Sample(size, float64(m.bytes[class]), "class", class)
	}
	w.Counter(objects, "Objects that were deleted: segments, old records and checkpoints, and unfinished uploads.")
	for _, class := range []string{goneOrphan, goneTrimmed, gonePruned, goneUpload} {
		w.Sample(objects, float64(m.objects[class]), "class", class)
	}
	w.Counter(runs, "Collections, by whether they got to delete all they wanted to.")
	w.Sample(runs, float64(m.ok), "result", "ok")
	w.Sample(runs, float64(m.failed), "result", "failed")
	if !m.last.IsZero() {
		w.Gauge(last, "When the last one that did was over, in Unix time.")
		w.Sample(last, float64(m.last.Unix()))
	}
}
