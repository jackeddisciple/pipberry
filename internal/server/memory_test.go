package server

import (
	"runtime"
	"testing"
	"time"
	"weak"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store/memory"
)

// An agent has no use for records it answered for, however they are stored.
func TestAnAgentLetsGoOfWhatItWrote(t *testing.T) {
	for name, tune := range map[string]func(*AgentConfig){
		"segments": func(*AgentConfig) {},
		"inline":   func(c *AgentConfig) { c.Writer.InlineBytes = format.MaxInline },
		"shared":   func(c *AgentConfig) { c.Writer.Shared = true },
	} {
		t.Run(name, func(t *testing.T) {
			a := startTuned(t, memory.New(memory.Config{}), tune)
			mustCreate(t, a, "orders", 2)
			var written []weak.Pointer[byte]
			for seq := range uint64(5) {
				for p := range uint32(2) {
					value := make([]byte, 10<<10)
					written = append(written, weak.Make(&value[0]))
					mustProduce(t, a, writer.Produce{Topic: "orders", Partition: p, Producer: producerA, Seq: seq, Records: []format.Record{{Value: value}}}, core.Committed)
				}
			}
			held := func() (n int) {
				runtime.GC()
				for _, w := range written {
					if w.Value() != nil {
						n++
					}
				}
				return n
			}
			for end := time.Now().Add(5 * time.Second); held() > 0; time.Sleep(10 * time.Millisecond) {
				if time.Now().After(end) {
					t.Fatalf("%d of %d batches are still in memory", held(), len(written))
				}
			}
		})
	}
}
