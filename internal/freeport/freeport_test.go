package freeport

import (
	"net"
	"strconv"
	"testing"
)

func TestNobodyIsGivenThePortByChance(t *testing.T) {
	seen := map[string]bool{}
	for range 200 {
		port, err := Get()
		if err != nil {
			t.Fatal(err)
		}
		if n, err := strconv.Atoi(port); err != nil || n < 1024 || n >= 32768 {
			t.Fatalf("port %q is one that Linux gives to whoever asks for any", port)
		}
		if seen[port] {
			t.Fatalf("port %s twice", port)
		}
		seen[port] = true
	}
}

func TestAPortInUseIsPassedOver(t *testing.T) {
	first, err := Get()
	if err != nil {
		t.Fatal(err)
	}
	n, err := strconv.Atoi(first)
	if err != nil {
		t.Fatal(err)
	}
	next := strconv.Itoa(from + (n-from+1)%many)
	if ln, err := net.Listen("tcp", "127.0.0.1:"+next); err == nil {
		defer ln.Close()
	}
	if got, err := Get(); err != nil || got == next {
		t.Fatalf("got %s although it is in use, %v", got, err)
	}
}
