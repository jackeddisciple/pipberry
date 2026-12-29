// Command agents runs what SDKs in other languages are tested against: the
// simulated agents of the conformance vectors, and real ones that share a
// bucket in memory. It prints where they are and ends with its input, so it
// does not outlive the tests that started it.
package main

import (
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"

	"github.com/jackeddisciple/pipberry/internal/server"
	"github.com/jackeddisciple/pipberry/sdk/conformance"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:0", "where to serve")
	flag.Parse()
	if err := run(*listen, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(listen string, in io.Reader, out io.Writer) error {
	h, err := handler()
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	srv := server.NewHTTPServer("", h, nil, slog.New(slog.DiscardHandler))
	go func() { _ = server.Serve(srv, ln) }()
	defer srv.Close()
	fmt.Fprintln(out, "http://"+ln.Addr().String())
	_, err = io.Copy(io.Discard, in)
	return err
}

func handler() (http.Handler, error) {
	vectors, err := conformance.Vectors()
	if err != nil {
		return nil, err
	}
	real := &clusters{running: map[string]*cluster{}}
	agents := http.NewServeMux()
	agents.HandleFunc("POST /real", real.create)
	agents.HandleFunc("POST /real/{id}/kill/{agent}", real.kill)
	agents.HandleFunc("POST /real/{id}/start/{agent}", real.start)
	agents.HandleFunc("POST /real/{id}/stop", real.stop)
	mux := http.NewServeMux()
	mux.Handle("/", conformance.Handler(vectors))
	for _, path := range []string{"/real", "/real/"} {
		mux.Handle(path, server.CORS([]string{"*"}, agents))
	}
	return mux, nil
}
