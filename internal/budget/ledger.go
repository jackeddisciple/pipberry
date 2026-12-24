// Package budget keeps what was sent to each bucket this month in a local
// file, and decides before a run whether it may start and what it may send.
package budget

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
)

const Schema = 1

// Requests are booked in blocks, so that the file is not written for each.
const (
	blockA = 100
	blockB = 1000
)

func blockOf(c store.Class) uint64 {
	if c == store.ClassA {
		return blockA
	}
	return blockB
}

// ErrMonth: the month's budget is used up.
var ErrMonth = errors.New("budget: nothing left this month")

// Spent counts requests by the classes a provider bills.
type Spent struct {
	ClassA uint64 `json:"class_a"`
	ClassB uint64 `json:"class_b"`
}

func SpentOf(u store.Usage) Spent {
	return Spent{ClassA: u.ByClass(store.ClassA), ClassB: u.ByClass(store.ClassB)}
}

func (s *Spent) of(c store.Class) *uint64 {
	switch c {
	case store.ClassA:
		return &s.ClassA
	case store.ClassB:
		return &s.ClassB
	default:
		return nil
	}
}

func (s *Spent) add(c store.Class, n uint64) {
	if v := s.of(c); v != nil {
		*v += n
	}
}

// Minus is what is left of s once o is spent.
func (s Spent) Minus(o Spent) Spent {
	return Spent{s.ClassA - min(s.ClassA, o.ClassA), s.ClassB - min(s.ClassB, o.ClassB)}
}

// Key is what usage is kept apart by.
type Key struct{ Provider, Bucket string }

// Book is the content of the ledger. Months are calendar months in UTC.
type Book struct {
	Schema int `json:"schema"`
	// Limits are monthly limits set by hand, by provider. The others follow
	// from the free tier in the profile.
	Limits map[string]Spent `json:"limits,omitempty"`
	// Months holds what was sent by month, provider and bucket.
	Months map[string]map[string]map[string]Spent `json:"months"`
}

func (b *Book) Of(month string, k Key) Spent { return b.Months[month][k.Provider][k.Bucket] }

// Total is for all buckets of a provider: free tiers are per account.
func (b *Book) Total(month, provider string) Spent {
	var sum Spent
	for _, s := range b.Months[month][provider] {
		sum.ClassA += s.ClassA
		sum.ClassB += s.ClassB
	}
	return sum
}

func (b *Book) Set(month string, k Key, s Spent) {
	if b.Months == nil {
		b.Months = map[string]map[string]map[string]Spent{}
	}
	if b.Months[month] == nil {
		b.Months[month] = map[string]map[string]Spent{}
	}
	if b.Months[month][k.Provider] == nil {
		b.Months[month][k.Provider] = map[string]Spent{}
	}
	b.Months[month][k.Provider][k.Bucket] = s
}

func (b *Book) add(month string, k Key, s Spent) {
	sum := b.Of(month, k)
	b.Set(month, k, Spent{ClassA: addUp(sum.ClassA, s.ClassA), ClassB: addUp(sum.ClassB, s.ClassB)})
}

// Limit is what a provider may be sent in a month, nil if only its price
// limits it.
func (b *Book) Limit(p *store.Profile) *Spent {
	if l, ok := b.Limits[p.Provider]; ok {
		return &l
	}
	if f := p.FreeTier; f != nil {
		return &Spent{ClassA: f.ClassAPerMonth, ClassB: f.ClassBPerMonth}
	}
	return nil
}

// SetLimit replaces the limit of a provider. Nil goes back to its profile.
func (b *Book) SetLimit(provider string, l *Spent) {
	if l == nil {
		delete(b.Limits, provider)
		return
	}
	if b.Limits == nil {
		b.Limits = map[string]Spent{}
	}
	b.Limits[provider] = *l
}

func (b *Book) validate() error {
	if b.Schema != Schema {
		return fmt.Errorf("schema %d, and this version reads %d", b.Schema, Schema)
	}
	for m := range b.Months {
		if _, err := time.Parse("2006-01", m); err != nil {
			return fmt.Errorf("%q is not a month", m)
		}
	}
	return nil
}

// Ledger is the file. Any number of processes may use it at once.
type Ledger struct {
	path string
	now  func() time.Time
}

func Open(path string) *Ledger { return &Ledger{path: path, now: time.Now} }

// DefaultPath is ~/.pipberry/budget.json.
func DefaultPath() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("budget: %w", err)
	}
	return filepath.Join(home, ".pipberry", "budget.json"), nil
}

func (l *Ledger) Path() string { return l.path }

// Month is the one that requests are booked in now.
func (l *Ledger) Month() string { return l.now().UTC().Format("2006-01") }

func (l *Ledger) Read() (*Book, error) {
	raw, err := os.ReadFile(l.path)
	if errors.Is(err, fs.ErrNotExist) {
		return &Book{Schema: Schema}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("budget: %w", err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var b Book
	err = dec.Decode(&b)
	if err == nil {
		err = b.validate()
	}
	if err == nil && dec.Decode(new(any)) != io.EOF {
		err = errors.New("more than one document")
	}
	if err != nil {
		return nil, fmt.Errorf("budget: %s cannot be read, so nobody knows what was sent: %w (repair it, or start over with pipberry budget reset --all)", l.path, err)
	}
	return &b, nil
}

// Update changes the file while nobody else can.
func (l *Ledger) Update(change func(*Book) error) error {
	return l.locked(func() error {
		b, err := l.Read()
		if err != nil {
			return err
		}
		if err := change(b); err != nil {
			return err
		}
		return l.write(b)
	})
}

// Reset starts the file over, whatever is in it.
func (l *Ledger) Reset() error {
	return l.locked(func() error { return l.write(&Book{Schema: Schema}) })
}

func (l *Ledger) locked(do func() error) error {
	if err := os.MkdirAll(filepath.Dir(l.path), 0o700); err != nil {
		return fmt.Errorf("budget: %w", err)
	}
	// A file of its own, as the ledger itself is replaced.
	f, err := os.OpenFile(l.path+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("budget: %w", err)
	}
	defer f.Close()
	if err := lock(f); err != nil {
		return fmt.Errorf("budget: locking %s: %w", f.Name(), err)
	}
	return do()
}

func (l *Ledger) write(b *Book) error {
	if b.Months == nil {
		b.Months = map[string]map[string]map[string]Spent{}
	}
	raw, err := json.MarshalIndent(b, "", "  ")
	if err != nil {
		return fmt.Errorf("budget: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(l.path), ".budget-*")
	if err != nil {
		return fmt.Errorf("budget: %w", err)
	}
	_, err = tmp.Write(append(raw, '\n'))
	err = errors.Join(err, tmp.Sync(), tmp.Close())
	if err == nil {
		err = os.Rename(tmp.Name(), l.path)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return fmt.Errorf("budget: %w", err)
	}
	return nil
}

// Lend books at once all that a program may send which counts its requests
// itself. settle books what it did send instead; without that all of it
// counts.
func (l *Ledger) Lend(k Key, limit *Spent, caps Spent) (settle func(used Spent) error, err error) {
	month := l.Month()
	err = l.Update(func(b *Book) error {
		if limit != nil {
			if left := limit.Minus(b.Total(month, k.Provider)); caps.ClassA > left.ClassA || caps.ClassB > left.ClassB {
				return fmt.Errorf("%w for %s: %d class A and %d class B requests are left and the run may need %d and %d", ErrMonth, k.Provider, left.ClassA, left.ClassB, caps.ClassA, caps.ClassB)
			}
		}
		b.add(month, k, caps)
		return nil
	})
	return func(used Spent) error {
		return l.Update(func(b *Book) error {
			b.Set(month, k, b.Of(month, k).Minus(caps))
			b.add(month, k, used)
			return nil
		})
	}, err
}

// Run books what one process sends to a bucket, before it is sent. After a
// crash the ledger says up to a block too much, never too little.
type Run struct {
	l       *Ledger
	key     Key
	limit   *Spent
	reserve uint64

	mu    sync.Mutex
	month string
	// open is booked and not sent yet, kept the class B of it that only
	// reserved reads may use.
	open Spent
	kept uint64
	// free is what the limit left for anybody when the file was last read.
	free Spent
}

// Start books a reserve for reading back. A nil limit is none.
func (l *Ledger) Start(k Key, limit *Spent, reserve uint64) (*Run, error) {
	r := &Run{l: l, key: k, limit: limit, reserve: reserve}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.turn(l.Month()); err != nil {
		return nil, err
	}
	return r, nil
}

// turn begins a month with the reserve, and gives back what the last one
// has no more use for.
func (r *Run) turn(month string) error {
	free, err := r.update(month, func(b *Book, free Spent) error {
		if free.ClassB < r.reserve {
			return fmt.Errorf("%w for %s: %d class B requests are left and %d are kept for reading back", ErrMonth, r.key.Provider, free.ClassB, r.reserve)
		}
		r.giveBack(b)
		b.add(month, r.key, Spent{ClassB: r.reserve})
		return nil
	})
	if err == nil {
		r.month, r.free, r.open, r.kept = month, free, Spent{}, r.reserve
	}
	return err
}

// update changes the ledger, told what the limit still leaves for anybody,
// and returns what it leaves after that.
func (r *Run) update(month string, change func(b *Book, free Spent) error) (free Spent, err error) {
	left := func(b *Book) Spent {
		if r.limit == nil {
			return Spent{ClassA: math.MaxUint64, ClassB: math.MaxUint64}
		}
		return r.limit.Minus(b.Total(month, r.key.Provider))
	}
	err = r.l.Update(func(b *Book) error {
		if err := change(b, left(b)); err != nil {
			return err
		}
		free = left(b)
		return nil
	})
	return free, err
}

func (r *Run) giveBack(b *Book) {
	if r.month != "" {
		b.Set(r.month, r.key, b.Of(r.month, r.key).Minus(Spent{ClassA: r.open.ClassA, ClassB: r.open.ClassB + r.kept}))
	}
}

// Take has one request booked. After an error it must not be sent.
func (r *Run) Take(c store.Class, reserved bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	open := r.open.of(c)
	if open == nil {
		return nil
	}
	if m := r.l.Month(); m != r.month {
		if err := r.turn(m); err != nil {
			return err
		}
	}
	if *open == 0 && *r.free.of(c) > 0 {
		if err := r.refill(c); err != nil {
			return err
		}
	}
	switch {
	case *open > 0:
		*open--
	case c == store.ClassB && reserved && r.kept > 0:
		r.kept--
	default:
		return fmt.Errorf("%w for %s", ErrMonth, r.key.Provider)
	}
	return nil
}

func (r *Run) refill(c store.Class) error {
	var block Spent
	free, err := r.update(r.month, func(b *Book, free Spent) error {
		block.add(c, min(blockOf(c), *free.of(c)))
		b.add(r.month, r.key, block)
		return nil
	})
	if err == nil {
		r.free = free
		r.open.add(c, *block.of(c))
	}
	return err
}

// Open is what this month still allows, the reserve aside. Other processes
// may have used some of it since the last block.
func (r *Run) Open() (classA, classB uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return addUp(r.free.ClassA, r.open.ClassA), addUp(r.free.ClassB, r.open.ClassB)
}

// Used is the share of the month's limit that is spent, by anybody, as far
// as this run knows. There may be no limit.
func (r *Run) Used(c store.Class) (share float64, capped bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	open := r.open.of(c)
	if r.limit == nil || open == nil || *r.limit.of(c) == 0 {
		return 0, false
	}
	left := addUp(*r.free.of(c), *open)
	if c == store.ClassB {
		left = addUp(left, r.kept)
	}
	limit := *r.limit.of(c)
	return float64(limit-min(left, limit)) / float64(limit), true
}

// Close gives back what was booked and not sent.
func (r *Run) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	free, err := r.update(r.month, func(b *Book, _ Spent) error {
		r.giveBack(b)
		return nil
	})
	if err == nil {
		r.free, r.open, r.kept = free, Spent{}, 0
	}
	return err
}

func addUp(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

// Dollars rounds up to a cent, so what it prints is always enough.
func Dollars(v float64) string {
	return strings.TrimSuffix(fmt.Sprintf("%.2f", max(0, math.Ceil(v*100-1e-9)/100)), ".00")
}
