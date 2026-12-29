package server

import (
	"net"
	"net/http"
	"net/url"
	"strings"
)

// What a page may send, and which headers of an answer it may see: those of
// Connect and gRPC-Web, and who answered.
const (
	corsMethods = "GET, POST"
	corsHeaders = "Authorization, Content-Type, Connect-Protocol-Version, Connect-Timeout-Ms, Grpc-Timeout, X-Grpc-Web, X-User-Agent, Traceparent, Tracestate"
	corsExposes = AgentHeader + ", Retry-After, Grpc-Status, Grpc-Message, Grpc-Status-Details-Bin"
	// corsMaxAge is the longest any browser keeps the answer to a preflight.
	corsMaxAge = "7200"
)

// CORS lets pages of the given origins use next from a browser: "*" is every
// page, and "localhost" one that comes from the same machine, on any port.
// Cookies are never asked for, so a page can only do what its token is good for.
func CORS(origins []string, next http.Handler) http.Handler {
	if len(origins) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin, h := r.Header.Get("Origin"), w.Header()
		h.Set("Vary", "Origin")
		if !mayCall(origins, origin) {
			next.ServeHTTP(w, r)
			return
		}
		h.Set("Access-Control-Allow-Origin", origin)
		if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
			h.Set("Access-Control-Allow-Methods", corsMethods)
			h.Set("Access-Control-Allow-Headers", corsHeaders)
			h.Set("Access-Control-Max-Age", corsMaxAge)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		h.Set("Access-Control-Expose-Headers", corsExposes)
		next.ServeHTTP(w, r)
	})
}

func mayCall(origins []string, origin string) bool {
	if origin == "" {
		return false
	}
	for _, o := range origins {
		if o == "*" || strings.EqualFold(o, origin) || o == "localhost" && fromHere(origin) {
			return true
		}
	}
	return false
}

func fromHere(origin string) bool {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "http" && u.Scheme != "https" {
		return false
	}
	host := u.Hostname()
	ip := net.ParseIP(host)
	return host == "localhost" || strings.HasSuffix(host, ".localhost") || ip != nil && ip.IsLoopback()
}
