// Package freeport finds TCP ports for servers that have to be told one.
package freeport

import (
	"errors"
	"math/rand/v2"
	"net"
	"strconv"
	"sync/atomic"
	"time"
)

// Linux gives ports from 32768 on to whoever asks for any, clients that
// connect included; macOS and Windows start higher. One of those may be gone
// before the server is up, or back.
const from, many = 20_000, 12_000

var (
	start  = rand.Uint32N(many)
	looked atomic.Uint32
)

// Get returns a local port that is free, and another one each time.
func Get() (string, error) {
	for range many {
		port := strconv.Itoa(from + int(start+looked.Add(1))%many)
		if free("127.0.0.1:" + port) {
			return port, nil
		}
	}
	return "", errors.New("freeport: none is free")
}

// free asks whether anybody answers too: macOS lets a server on one address
// have the port of a server on all of them.
func free(addr string) bool {
	if conn, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		_ = conn.Close()
		return false
	}
	ln, err := net.Listen("tcp", addr)
	return err == nil && ln.Close() == nil
}
