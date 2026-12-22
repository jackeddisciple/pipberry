package verifier

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// ErrNotFound is what Get returns for a key that is not there.
var ErrNotFound = errors.New("no such object")

type Object struct {
	Key  string
	Size int64
}

// Source is where a bucket is read from. There is no way to write to one.
type Source interface {
	// List visits the objects under prefix with keys after the one given,
	// in key order, until visit returns false.
	List(ctx context.Context, prefix, after string, visit func(Object) bool) error
	// Get reads up to size bytes from offset. A size of 0 reads to the end.
	Get(ctx context.Context, key string, offset, size int64) ([]byte, error)
}

// Metered is a source that costs requests.
type Metered interface {
	Source
	Requests() Requests
	// Budget is the most it will send of each class, 0 for no limit.
	Budget() Requests
}

// Files is a snapshot in memory.
type Files map[string][]byte

func (f Files) List(ctx context.Context, prefix, after string, visit func(Object) bool) error {
	for _, key := range slices.Sorted(maps.Keys(f)) {
		if strings.HasPrefix(key, prefix) && key > after && !visit(Object{key, int64(len(f[key]))}) {
			break
		}
	}
	return ctx.Err()
}

func (f Files) Get(ctx context.Context, key string, offset, size int64) ([]byte, error) {
	b, ok := f[key]
	if !ok {
		return nil, fmt.Errorf("%s: %w", key, ErrNotFound)
	}
	b = b[min(offset, int64(len(b))):]
	if size > 0 {
		b = b[:min(size, int64(len(b)))]
	}
	return b, ctx.Err()
}

// Directory is a snapshot on disk: every file is an object, named by its
// path.
type Directory struct {
	root    *os.Root
	objects []Object
}

func OpenDirectory(path string) (*Directory, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, err
	}
	d := &Directory{root: root}
	err = fs.WalkDir(root.FS(), ".", func(name string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() {
			return err
		}
		info, err := e.Info()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s is not a regular file", filepath.Join(path, name))
		}
		d.objects = append(d.objects, Object{name, info.Size()})
		return nil
	})
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	slices.SortFunc(d.objects, func(a, b Object) int { return strings.Compare(a.Key, b.Key) })
	return d, nil
}

func (d *Directory) Close() error { return d.root.Close() }

func (d *Directory) List(ctx context.Context, prefix, after string, visit func(Object) bool) error {
	i, _ := slices.BinarySearchFunc(d.objects, max(prefix, after), func(o Object, key string) int { return strings.Compare(o.Key, key) })
	for _, o := range d.objects[i:] {
		if !strings.HasPrefix(o.Key, prefix) {
			break
		}
		if o.Key > after && !visit(o) {
			break
		}
	}
	return ctx.Err()
}

func (d *Directory) Get(ctx context.Context, key string, offset, size int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := d.root.Open(filepath.FromSlash(key))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%s: %w", key, ErrNotFound)
	}
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	if size == 0 {
		info, err := f.Stat()
		if err != nil {
			return nil, err
		}
		size = max(info.Size()-offset, 0)
	}
	return io.ReadAll(io.NewSectionReader(f, offset, size))
}
