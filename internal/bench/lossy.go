package bench

import (
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync"
)

// newLossy serves a store, and closes the connection instead of passing on a
// share of its replies: the request was served, and nobody hears of it.
func newLossy(endpoint string, share float64, seed uint64) (*httptest.Server, error) {
	to, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}
	var mu sync.Mutex
	r := rand.New(rand.NewPCG(seed, 2))
	unlucky := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return r.Float64() < share
	}
	proxy := &httputil.ReverseProxy{
		// The host stays what the agent signed.
		Rewrite:   func(r *httputil.ProxyRequest) { r.Out.URL.Scheme, r.Out.URL.Host = to.Scheme, to.Host },
		Transport: &http.Transport{MaxIdleConnsPerHost: 256, DisableCompression: true},
		ModifyResponse: func(res *http.Response) error {
			if unlucky() {
				res.Body.Close()
				panic(http.ErrAbortHandler)
			}
			return nil
		},
	}
	return httptest.NewServer(proxy), nil
}
