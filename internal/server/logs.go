package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/writer"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

// Log formats.
const (
	LogJSON = "json"
	LogText = "text"
)

// Keys and values of records never go into a log, in any encoding. What is
// logged names them: by group, generation, epoch and attempt.

func NewLogger(w io.Writer, format string, level slog.Level) *slog.Logger {
	opts := &slog.HandlerOptions{Level: level}
	if format == LogText {
		return slog.New(slog.NewTextHandler(w, opts))
	}
	return slog.New(slog.NewJSONHandler(w, opts))
}

func millis(d time.Duration) float64 { return float64(d.Microseconds()) / 1e3 }

// LogRequests logs what is sent to the store, as a warning if the store did
// not do its part. Missing and existing objects are part of the protocol.
func LogRequests(log *slog.Logger) func(store.Exchange) {
	return func(x store.Exchange) {
		level := slog.LevelWarn
		switch {
		case x.Outcome == store.OK || x.Outcome == store.NotFound || x.Outcome == store.PreconditionFailed, errors.Is(x.Err, context.Canceled):
			level = slog.LevelDebug
		}
		if !log.Enabled(context.Background(), level) {
			return
		}
		msg, attrs := "store request", []slog.Attr{slog.String("op", x.Op.String()), slog.String("key", x.Key), slog.String("outcome", x.Outcome.String()), slog.Int("status", x.Status), slog.Float64("ms", millis(x.Took))}
		if !x.Op.Valid() {
			msg, attrs = "store credentials", []slog.Attr{slog.String("key", x.Key)}
		}
		if x.Attempt != "" {
			attrs = append(attrs, slog.String("attempt", x.Attempt))
		}
		if x.ID != "" {
			attrs = append(attrs, slog.String("request_id", x.ID))
		}
		if x.Err != nil {
			attrs = append(attrs, slog.String("err", x.Err.Error()))
		}
		log.LogAttrs(context.Background(), level, msg, attrs...)
	}
}

var attemptLevels = map[writer.Outcome]slog.Level{
	writer.Committed: slog.LevelDebug, writer.ReadBackOurs: slog.LevelInfo, writer.Fenced: slog.LevelInfo,
	writer.Uncertain: slog.LevelWarn, writer.Refused: slog.LevelWarn, writer.Impossible: slog.LevelError,
}

func logAttempt(log *slog.Logger, a writer.Attempt) {
	level := attemptLevels[a.Outcome]
	if !log.Enabled(context.Background(), level) {
		return
	}
	attrs := []slog.Attr{
		slog.String("cg", a.CG), slog.Uint64("gen", a.Gen), slog.Uint64("epoch", a.Epoch), slog.String("attempt", a.ID),
		slog.String("kind", string(a.Kind)), slog.String("outcome", string(a.Outcome)), slog.Int("creates", a.Creates), slog.Int("requests", a.Requests),
		slog.Float64("ms", millis(a.Decided-a.Sent)),
	}
	if a.Segment != "" {
		attrs = append(attrs, slog.String("segment", a.Segment))
	}
	if a.Reason != "" {
		attrs = append(attrs, slog.String("reason", string(a.Reason)))
	}
	log.LogAttrs(context.Background(), level, "commit", attrs...)
}

// maxLoggedBody is the most of one object that an alert shows.
const maxLoggedBody = 4 << 10

// logAlert reports what an operator must look at, with the objects involved:
// what may be shown of them, and else their size and hash.
func logAlert(log *slog.Logger, actor string, al core.Alert) {
	attrs := []any{"actor", actor, "code", string(al.Code), "reason", al.Reason}
	for i, o := range al.Objects {
		obj := []any{"key", o.Key, "bytes", len(o.Body), "sha256", format.SumSHA256(o.Body).String()}
		if body := shown(o); body != "" {
			obj = append(obj, "body", body)
		}
		attrs = append(attrs, slog.Group(fmt.Sprintf("object%d", i), obj...))
	}
	log.Error("alert", attrs...)
}

// shown is what a log may have of an object, "" if nothing.
func shown(o core.Object) string {
	text := ""
	switch kind := store.KindOf(o.Key); {
	case kind == store.KindCommit, kind == store.KindCheckpoint, o.Key == writer.AttemptObject:
		text = withoutRecords(o.Body)
	case kind == store.KindTopic, kind == store.KindOffset, kind == store.KindCluster, o.Key == writer.StateObject:
		text = string(o.Body)
	}
	if len(text) > maxLoggedBody || !utf8.ValidString(text) {
		return ""
	}
	return text
}

// withoutRecords is a commit record without the blocks that may be in it. Of
// one that breaks a rule only what comes before its entries is left, since the
// blocks could be anywhere in those.
func withoutRecords(raw []byte) string {
	if c, err := format.DecodeCommit(raw); err == nil {
		c.Entries = format.NamedEntries(c.Entries)
		if out, err := json.Marshal(c); err == nil && len(out) <= maxLoggedBody {
			return string(out)
		}
	}
	var all map[string]json.RawMessage
	if json.Unmarshal(raw, &all) != nil {
		return ""
	}
	head := map[string]json.RawMessage{}
	for _, field := range []string{"format", "cluster", "cg", "gen", "kind", "epoch", "writer", "prev", "created_ms"} {
		if v, ok := all[field]; ok {
			head[field] = v
		}
	}
	out, err := json.Marshal(head)
	if err != nil {
		return ""
	}
	return string(out)
}
