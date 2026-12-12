// Package dir serves a directory tree as a read-only bucket, for inspecting
// snapshots and dumps. Keys are slash-separated paths under the root.
package dir

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/store"
)

var errReadOnly = errors.New("dir: read-only store")

type Store struct{ root string }

var _ store.Store = (*Store)(nil)

func New(root string) (*Store, error) {
	st, err := os.Stat(root)
	if err != nil {
		return nil, err
	}
	if !st.IsDir() {
		return nil, fmt.Errorf("dir: %s is not a directory", root)
	}
	return &Store{root: root}, nil
}

func (s *Store) path(key string) (string, error) {
	if err := store.ValidateKey(key); err != nil {
		return "", err
	}
	p := filepath.FromSlash(key)
	if !filepath.IsLocal(p) {
		return "", fmt.Errorf("dir: key %q leaves the root", key)
	}
	return filepath.Join(s.root, p), nil
}

func fatal(err error) store.Result { return store.Result{Outcome: store.Fatal, Err: err} }

func (s *Store) Get(_ context.Context, req store.GetRequest) store.Result {
	if err := req.Validate(); err != nil {
		return fatal(err)
	}
	p, err := s.path(req.Key)
	if err != nil {
		return fatal(err)
	}
	body, err := os.ReadFile(p)
	if err != nil {
		if st, serr := os.Stat(p); errors.Is(err, fs.ErrNotExist) || serr == nil && st.IsDir() {
			return store.Result{Outcome: store.NotFound, Status: 404}
		}
		return fatal(err)
	}
	size := int64(len(body))
	if r := req.Range; r != nil {
		if r.Off >= size {
			return store.Result{Outcome: store.Fatal, Status: 416, Err: fmt.Errorf("dir: range starts past %d bytes", size)}
		}
		body = body[r.Off:min(size, r.Off+r.Len)]
	}
	return store.Result{Outcome: store.OK, Status: 200, Body: body, Size: size}
}

func (s *Store) Head(_ context.Context, key string) store.Result {
	p, err := s.path(key)
	if err != nil {
		return fatal(err)
	}
	st, err := os.Stat(p)
	switch {
	case errors.Is(err, fs.ErrNotExist) || err == nil && st.IsDir():
		return store.Result{Outcome: store.NotFound, Status: 404}
	case err != nil:
		return fatal(err)
	}
	return store.Result{Outcome: store.OK, Status: 200, Size: st.Size()}
}

func (s *Store) List(_ context.Context, req store.ListRequest) store.Result {
	var objs []store.ObjectInfo
	err := filepath.WalkDir(s.root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(s.root, path)
		if err != nil {
			return err
		}
		key := filepath.ToSlash(rel)
		if !strings.HasPrefix(key, req.Prefix) || key <= req.StartAfter {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		objs = append(objs, store.ObjectInfo{Key: key, Size: info.Size()})
		return nil
	})
	if err != nil {
		return fatal(err)
	}
	slices.SortFunc(objs, func(a, b store.ObjectInfo) int { return strings.Compare(a.Key, b.Key) })
	res := store.Result{Outcome: store.OK, Status: 200, Objects: objs}
	if n := req.Limit(); len(objs) > n {
		res.Objects, res.Truncated = objs[:n], true
	}
	return res
}

func (s *Store) Put(context.Context, store.PutRequest) store.Result { return fatal(errReadOnly) }

func (s *Store) Delete(context.Context, string) store.Result { return fatal(errReadOnly) }
