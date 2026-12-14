package planted

import (
	"io/ioutil"   // want `io/ioutil does I/O`
	"net"         // want `net does network I/O`
	"net/http"    // want `net/http does network I/O`
	"os"          // want `os does I/O`
	"os/exec"     // want `os/exec does I/O`
	"sync"        // want `sync is a sync primitive`
	"sync/atomic" // want `sync/atomic is a sync primitive`
	"syscall"     // want `syscall calls the operating system`
	"unsafe"      // want `unsafe can read memory layout`
)

var (
	_ = ioutil.Discard
	_ = net.IPv4len
	_ = http.MethodGet
	_ = os.Getpid
	_ = exec.Command
	_ sync.Mutex
	_ atomic.Int64
	_ = syscall.Getpid
	_ = unsafe.Sizeof(0)
)

func concurrency(ch chan int) { // want `channels synchronize goroutines`
	go func() {}() // want `go statements run in an order no seed controls`
	ch <- 1        // want `channel sends block`
	_ = <-ch       // want `channel receives block`
	select {       // want `select picks a ready case at random`
	default:
	}
	for range ch { // want `ranging over a channel blocks`
	}
	done := make(chan struct{}) // want `channels synchronize goroutines`
	close(done)
}
