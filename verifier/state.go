package verifier

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/verifier/internal/wire"
)

const (
	// saveEvery bounds what a killed audit has to do again.
	saveEvery       = 30 * time.Second
	saveEachRecords = 5000
	maxSavedAppends = 10_000
)

// State is what earlier audits of one target already checked, in a local
// file. Groups are saved only while nothing is wrong with them.
type State struct {
	path string
	mu   sync.Mutex
	file stateFile
	segs map[string]bool
	// pinned groups no longer fit what was saved, which stays as the proof.
	pinned map[string]bool
}

type stateFile struct {
	Format   int                   `json:"format"`
	Target   string                `json:"target"`
	Cluster  string                `json:"cluster,omitempty"`
	Groups   map[string]savedChain `json:"groups"`
	Segments []string              `json:"segments,omitempty"`
}

type savedChain struct {
	Gen         uint64               `json:"gen"`
	SHA256      wire.Hash            `json:"sha256"`
	CreatedMs   int64                `json:"created_ms"`
	Epoch       uint64               `json:"epoch"`
	Owner       string               `json:"owner"`
	Sealed      bool                 `json:"sealed,omitempty"`
	Successor   string               `json:"successor,omitempty"`
	Partitions  []savedPartition     `json:"partitions"`
	Floor       uint64               `json:"floor,omitempty"`
	Appends     []savedAppend        `json:"appends,omitempty"`
	Checkpoints map[uint64]wire.Hash `json:"checkpoints,omitempty"`
}

type savedPartition struct {
	Topic     string          `json:"topic"`
	Partition uint32          `json:"partition"`
	Next      uint64          `json:"next"`
	LogStart  uint64          `json:"log_start"`
	Producers []savedProducer `json:"producers,omitempty"`
}

type savedProducer struct {
	ID      wire.UUID    `json:"id"`
	Last    uint64       `json:"last"`
	WriteMs int64        `json:"write_ms"`
	Recent  []wire.Batch `json:"recent"`
}

type savedAppend struct {
	Gen       uint64    `json:"gen"`
	CreatedMs int64     `json:"created_ms,omitempty"`
	Sum       wire.Hash `json:"sum"`
}

// OpenState reads a state file, or starts one that is not there yet.
func OpenState(path, target string) (*State, error) {
	s := &State{path: path, segs: map[string]bool{}, pinned: map[string]bool{}, file: stateFile{Format: 1, Target: target, Groups: map[string]savedChain{}}}
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	var f stateFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, fmt.Errorf("%s is not a state file: %w", path, err)
	}
	if f.Format != 1 {
		return nil, fmt.Errorf("%s is a state file of format %d", path, f.Format)
	}
	if f.Target != target {
		return nil, fmt.Errorf("%s is about %s, not %s", path, f.Target, target)
	}
	for _, key := range f.Segments {
		s.segs[key] = true
	}
	if f.Groups != nil {
		s.file = f
	}
	return s, nil
}

// about ties the state to a cluster, so that a target that was emptied and
// used again is not judged by what it held before.
func (s *State) about(cluster string) error {
	if s == nil || cluster == "" {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file.Cluster != "" && s.file.Cluster != cluster {
		return fmt.Errorf("%s is about cluster %s and this is %s", s.path, s.file.Cluster, cluster)
	}
	s.file.Cluster = cluster
	return nil
}

func (s *State) chain(cg string) (savedChain, bool) {
	if s == nil {
		return savedChain{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	c, ok := s.file.Groups[cg]
	return c, ok
}

func (s *State) groups() []string {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Sorted(maps.Keys(s.file.Groups))
}

func (s *State) keep(cg string, c savedChain) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.file.Groups[cg] = c
}

// forget makes the next audit look at a group from the start.
func (s *State) forget(cg string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.pinned[cg] {
		delete(s.file.Groups, cg)
	}
}

func (s *State) pin(cg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pinned[cg] = true
}

func (s *State) checked(segment string) bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.segs[segment]
}

func (s *State) check(segment string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.segs[segment] = true
}

func (s *State) save() error {
	s.mu.Lock()
	s.file.Segments = slices.Sorted(maps.Keys(s.segs))
	raw, err := json.Marshal(s.file)
	s.mu.Unlock()
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.path), filepath.Base(s.path)+".*")
	if err != nil {
		return err
	}
	_, err = tmp.Write(raw)
	err = errors.Join(err, tmp.Sync(), tmp.Close())
	if err == nil {
		err = os.Rename(tmp.Name(), s.path)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
	}
	return err
}

// saving writes the state now and then until the returned function is
// called, which writes it one last time.
func (s *State) saving() func() error {
	if s == nil {
		return func() error { return nil }
	}
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(saveEvery)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
				// The last save reports what goes wrong here too.
				_ = s.save()
			case <-stop:
				return
			}
		}
	}()
	return func() error {
		close(stop)
		<-done
		return s.save()
	}
}

func (r *replay) save() savedChain {
	c := savedChain{Gen: r.gen, SHA256: r.sum, CreatedMs: r.createdMs, Epoch: r.epoch, Owner: r.owner, Sealed: r.sealed, Successor: r.successor, Floor: r.floor}
	for _, p := range r.snapshot().Partitions {
		s := savedPartition{Topic: p.Topic, Partition: p.Index, Next: p.Next, LogStart: p.LogStart}
		for _, u := range p.Producers {
			s.Producers = append(s.Producers, savedProducer{ID: u.ID, Last: u.LastSeq, WriteMs: u.LastWriteMs, Recent: u.Recent})
		}
		c.Partitions = append(c.Partitions, s)
	}
	// The next manifest starts at the newest checkpoint. What an older one
	// would need is left out, and floor says so.
	if len(r.checkpoints) > 0 {
		newest := slices.Max(slices.Collect(maps.Keys(r.checkpoints)))
		c.Floor = max(c.Floor, newest)
		c.Checkpoints = map[uint64]wire.Hash{newest: r.checkpoints[newest]}
	}
	appends := r.appends
	if n := len(appends) - maxSavedAppends; n > 0 {
		c.Floor = max(c.Floor, appends[n-1].gen)
	}
	for _, a := range slices.Backward(appends) {
		if a.gen <= c.Floor {
			break
		}
		c.Appends = append(c.Appends, savedAppend{a.gen, a.createdMs, a.sum})
	}
	slices.Reverse(c.Appends)
	return c
}

func (r *replay) restore(c savedChain) {
	ck := &wire.Checkpoint{Gen: c.Gen, SHA256: c.SHA256, CreatedMs: c.CreatedMs, Epoch: c.Epoch, Owner: c.Owner, Sealed: c.Sealed, Successor: c.Successor}
	for _, p := range c.Partitions {
		cp := wire.CheckpointPartition{Partition: wire.Partition{Topic: p.Topic, Index: p.Partition}, Next: p.Next, LogStart: p.LogStart}
		for _, u := range p.Producers {
			cp.Producers = append(cp.Producers, wire.ProducerState{ID: u.ID, LastSeq: u.Last, LastWriteMs: u.WriteMs, Recent: u.Recent})
		}
		ck.Partitions = append(ck.Partitions, cp)
	}
	r.load(ck)
	r.floor = c.Floor
	for _, a := range c.Appends {
		r.appends = append(r.appends, appended{a.Gen, a.CreatedMs, a.Sum})
	}
	maps.Copy(r.checkpoints, c.Checkpoints)
}

// after drops the generations up to gen from a list of runs. What it returns
// starts with an empty run, so that a gap right after gen shows.
func after(runs []span, gen uint64) []span {
	if gen == math.MaxUint64 {
		return nil
	}
	out := []span{{gen + 1, gen}}
	for _, r := range runs {
		if r.last > gen {
			out = append(out, span{max(r.first, gen+1), r.last})
		}
	}
	return out
}
