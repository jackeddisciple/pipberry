// Package s3test is an S3 endpoint in memory, for tests that want to go
// through HTTP and have no MinIO. It knows what the adapter and the verifier
// send and nothing else.
package s3test

import (
	"cmp"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackeddisciple/pipberry/internal/store"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// Server is one bucket, whatever name it is asked for by, over plain HTTP
// with the bucket in the path. As it also takes what is meant for a proxy,
// HTTP_PROXY makes it stand in for any endpoint there is.
type Server struct {
	*httptest.Server
	// Store holds the objects and takes faults.
	Store *memory.Store
	// Twice lists every object twice in a row, as MinIO does with some while
	// others are written.
	Twice   bool
	arrived store.Counter
}

func New() *Server { return NewWith(memory.Config{}) }

// NewWith is New for a store that may break its promises.
func NewWith(cfg memory.Config) *Server {
	s := &Server{Store: memory.New(cfg)}
	s.Server = httptest.NewServer(http.HandlerFunc(s.serve))
	return s
}

// Usage counts every request that arrived, as a provider would bill it.
func (s *Server) Usage() store.Usage { return s.arrived.Usage() }

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	_, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	ctx, q := r.Context(), r.URL.Query()
	op := map[string]store.Op{http.MethodPut: store.OpPut, http.MethodPost: store.OpPut, http.MethodDelete: store.OpDelete, http.MethodHead: store.OpHead, http.MethodGet: store.OpGet}[r.Method]
	if r.Method == http.MethodGet && (q.Has("list-type") || q.Has("uploads")) {
		op = store.OpList
	}
	s.arrived.Add(op)
	switch {
	case !op.Valid() || r.Method == http.MethodPost:
		answer(w, store.Result{Outcome: store.Fatal, Status: http.StatusNotImplemented, Code: "NotImplemented"})
	case r.Method == http.MethodPut && key == "":
	case r.Method == http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return
		}
		cond := store.Unconditional()
		if etag := r.Header.Get("If-Match"); etag != "" {
			cond = store.IfMatch(etag)
		} else if r.Header.Get("If-None-Match") == "*" {
			cond = store.IfAbsent()
		}
		req := store.PutRequest{Key: key, Body: body, Cond: cond}
		if sum, err := base64.StdEncoding.DecodeString(r.Header.Get("X-Amz-Checksum-Sha256")); err == nil {
			copy(req.SHA256[:], sum)
		}
		answer(w, s.Store.Put(ctx, req))
	case r.Method == http.MethodDelete:
		answer(w, s.Store.Delete(ctx, key))
	case r.Method == http.MethodHead:
		res := s.Store.Head(ctx, key)
		w.Header().Set("Content-Length", strconv.FormatInt(res.Size, 10))
		answer(w, res)
	case q.Has("uploads"):
		document(w, "ListMultipartUploadsResult", nil)
	case q.Has("list-type"):
		s.list(w, r)
	default:
		req := store.GetRequest{Key: key}
		var first, last int64
		if n, _ := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &first, &last); n == 2 {
			req.Range = &store.ByteRange{Off: first, Len: last - first + 1}
		}
		res := s.Store.Get(ctx, req)
		if res.Status == http.StatusPartialContent {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, first+int64(len(res.Body))-1, res.Size))
		}
		if res.Outcome == store.OK {
			w.Header().Set("Content-Length", strconv.Itoa(len(res.Body)))
		}
		answer(w, res)
	}
}

func (s *Server) list(w http.ResponseWriter, r *http.Request) {
	type entry struct {
		Key          string
		Size         int64
		ETag         string
		LastModified string
	}
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("max-keys"))
	res := s.Store.List(r.Context(), store.ListRequest{Prefix: q.Get("prefix"), StartAfter: cmp.Or(q.Get("continuation-token"), q.Get("start-after")), Max: limit})
	if res.Outcome != store.OK {
		answer(w, res)
		return
	}
	page := struct {
		IsTruncated           bool
		KeyCount              int
		EncodingType          string `xml:",omitempty"`
		NextContinuationToken string `xml:",omitempty"`
		Contents              []entry
	}{IsTruncated: res.Truncated, KeyCount: len(res.Objects), EncodingType: q.Get("encoding-type")}
	now := time.Now().UTC().Format(time.RFC3339)
	for _, o := range res.Objects {
		key := o.Key
		if page.EncodingType == "url" {
			key = url.QueryEscape(key)
		}
		page.Contents = append(page.Contents, entry{key, o.Size, o.ETag, now})
		if s.Twice {
			page.Contents = append(page.Contents, entry{key, o.Size, o.ETag, now})
		}
		if res.Truncated {
			page.NextContinuationToken = o.Key
		}
	}
	document(w, "ListBucketResult", page)
}

func answer(w http.ResponseWriter, r store.Result) {
	if r.ETag != "" {
		w.Header().Set("ETag", r.ETag)
	}
	if r.Outcome == store.OK {
		w.WriteHeader(cmp.Or(r.Status, http.StatusOK))
		_, _ = w.Write(r.Body)
		return
	}
	if r.Status == 0 {
		// Nobody can tell what became of it: hang up without a word.
		panic(http.ErrAbortHandler)
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(r.Status)
	_ = xml.NewEncoder(w).Encode(struct {
		XMLName xml.Name `xml:"Error"`
		Code    string
	}{Code: cmp.Or(r.Code, http.StatusText(r.Status))})
}

func document(w http.ResponseWriter, name string, v any) {
	if v == nil {
		v = struct{}{}
	}
	w.Header().Set("Content-Type", "application/xml")
	_ = xml.NewEncoder(w).EncodeElement(v, xml.StartElement{Name: xml.Name{Local: name}})
}
