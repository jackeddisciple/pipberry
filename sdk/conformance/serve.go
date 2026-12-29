package conformance

import (
	"embed"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"sync"

	"github.com/jackeddisciple/pipberry/internal/server"
)

//go:embed vectors/*.json
var files embed.FS

// Vectors are those in vectors/, as of when the program was built.
func Vectors() ([]Vector, error) { return load(files, "vectors") }

// Started is a vector's cluster over HTTP: how to name it, and the agents a
// client is told about.
type Started struct {
	ID   string   `json:"id"`
	URLs []string `json:"urls"`
}

// Handler lets a client in any language run the vectors, a page in a browser
// included:
//
//	GET  /vectors               every vector
//	POST /clusters              {"vector": "happy-path"} starts its agents, see Started
//	POST /clusters/{id}/trim    a Trim, for a trim step
//	POST /clusters/{id}/check   {"results": [...], "reads": [...]} stops them and answers {"diffs": [...]}
func Handler(vectors []Vector) http.Handler {
	var mu sync.Mutex
	running, last := map[string]*Cluster{}, 0
	find := func(w http.ResponseWriter, r *http.Request, forget bool) *Cluster {
		mu.Lock()
		defer mu.Unlock()
		id := r.PathValue("id")
		c := running[id]
		if c == nil {
			http.Error(w, "no cluster "+strconv.Quote(id), http.StatusNotFound)
		} else if forget {
			delete(running, id)
		}
		return c
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /vectors", func(w http.ResponseWriter, _ *http.Request) { answer(w, vectors) })
	mux.HandleFunc("POST /clusters", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Vector string `json:"vector"`
		}
		if !read(w, r, &in) {
			return
		}
		i := slices.IndexFunc(vectors, func(v Vector) bool { return v.Name == in.Vector })
		if i < 0 {
			http.Error(w, "no vector "+strconv.Quote(in.Vector), http.StatusNotFound)
			return
		}
		c := Start(vectors[i])
		mu.Lock()
		last++
		id := strconv.Itoa(last)
		running[id] = c
		mu.Unlock()
		answer(w, Started{ID: id, URLs: c.URLs()})
	})
	mux.HandleFunc("POST /clusters/{id}/trim", func(w http.ResponseWriter, r *http.Request) {
		var t Trim
		if c := find(w, r, false); c != nil && read(w, r, &t) {
			c.Trim(t)
			w.WriteHeader(http.StatusNoContent)
		}
	})
	mux.HandleFunc("POST /clusters/{id}/check", func(w http.ResponseWriter, r *http.Request) {
		c := find(w, r, true)
		if c == nil {
			return
		}
		defer c.Close()
		var got struct {
			Results []Outcome     `json:"results"`
			Reads   []ReadOutcome `json:"reads"`
		}
		if read(w, r, &got) {
			answer(w, map[string][]string{"diffs": append([]string{}, c.Check(got.Results, got.Reads...)...)})
		}
	})
	return server.CORS([]string{"*"}, mux)
}

func read(w http.ResponseWriter, r *http.Request, into any) bool {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func answer(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
