package server

import (
	"cmp"
	"maps"
	"time"

	"github.com/jackeddisciple/pipberry/internal/core/reader"
)

// DefaultReaderIdle leaves a consumer that polls now and then its warm reader.
const DefaultReaderIdle = 5 * time.Minute

func (a *Agent) startResting() {
	idle := cmp.Or(a.cfg.ReaderIdle, DefaultReaderIdle)
	a.work.Go(func() {
		look := time.NewTicker(idle / 5)
		defer look.Stop()
		for {
			select {
			case <-look.C:
				a.restReaders(idle)
			case <-a.ctx.Done():
				return
			}
		}
	})
}

// restReaders has the agent forget logs that others serve and that nobody
// reads here any more. The logs it serves it needs for retention.
func (a *Agent) restReaders(idle time.Duration) {
	a.mu.Lock()
	readers := maps.Clone(a.readers)
	a.mu.Unlock()
	for cg, rd := range readers {
		if a.meters.serves(cg) {
			continue
		}
		out, err := rd.Call(a.ctx, reader.Rest{Idle: idle})
		if err != nil {
			continue
		}
		if n := out.(reader.Rested).Appends; n > 0 {
			a.log.Info("log forgotten", "cg", cg, "appends", n)
		}
	}
}
