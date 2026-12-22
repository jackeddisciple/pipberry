// Package audit runs pipberry-verify on simulated and real buckets. The
// verifier shares no code with the engine, so it is run as a program and
// not linked in.
package audit

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/sim"
)

const Program = "pipberry-verify"

// ExitIncomplete is the verifier's exit code when it could not finish.
const ExitIncomplete = 3

// Find locates the verifier: the path given, if any, then next to this
// program, then on PATH.
func Find(path string) (string, error) {
	if path != "" {
		return exec.LookPath(path)
	}
	if self, err := os.Executable(); err == nil {
		if self, err = filepath.EvalSymlinks(self); err == nil {
			if found, err := exec.LookPath(filepath.Join(filepath.Dir(self), Program)); err == nil {
				return found, nil
			}
		}
	}
	found, err := exec.LookPath(Program)
	if err != nil {
		return "", fmt.Errorf("%s is neither next to pipberry nor on PATH: make build puts both in bin/", Program)
	}
	return found, nil
}

type Finding struct {
	Code     string `json:"code"`
	Severity string `json:"severity"`
	CG       string `json:"cg"`
	Gen      uint64 `json:"gen"`
	Message  string `json:"message"`
}

func (f Finding) String() string {
	at := ""
	if f.CG != "" {
		at = fmt.Sprintf(" %s @%d", f.CG, f.Gen)
	}
	return f.Code + at + ": " + f.Message
}

// Report is the part of the verifier's report its callers here need.
type Report struct {
	Mode     string `json:"mode"`
	Complete bool   `json:"complete"`
	Reason   string `json:"reason"`
	Requests struct {
		ClassA uint64 `json:"class_a"`
		ClassB uint64 `json:"class_b"`
	} `json:"requests"`
	Summary struct {
		Groups      uint64 `json:"groups"`
		Records     uint64 `json:"records"`
		Checkpoints uint64 `json:"checkpoints"`
		Topics      uint64 `json:"topics"`
		Consumers   uint64 `json:"consumers"`
		Segments    uint64 `json:"segments"`
	} `json:"summary"`
	Findings []Finding `json:"findings"`
}

// Bad are the findings that are more than information.
func (r *Report) Bad() []Finding {
	var out []Finding
	for _, f := range r.Findings {
		if f.Severity != "info" {
			out = append(out, f)
		}
	}
	return out
}

// Run audits a target. What the audit finds is in the report, an error
// means there is none.
func Run(ctx context.Context, program, target string, args ...string) (*Report, error) {
	return run(ctx, program, nil, append([]string{target}, args...))
}

// Snapshot audits objects that are in no bucket.
func Snapshot(ctx context.Context, program string, objects map[string][]byte, args ...string) (*Report, error) {
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	for _, key := range core.SortedKeys(objects) {
		if err := w.WriteHeader(&tar.Header{Name: key, Size: int64(len(objects[key])), Mode: 0o600}); err != nil {
			return nil, err
		}
		if _, err := w.Write(objects[key]); err != nil {
			return nil, err
		}
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return run(ctx, program, &b, append([]string{"-"}, args...))
}

func run(ctx context.Context, program string, stdin io.Reader, args []string) (*Report, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, program, append(args, "--json")...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, &stdout, &stderr
	err := cmd.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		return nil, err
	}
	var r Report
	if bad := json.Unmarshal(stdout.Bytes(), &r); bad != nil {
		return nil, fmt.Errorf("%s: %w: %s", Program, errors.Join(err, bad), strings.TrimSpace(stderr.String()))
	}
	return &r, nil
}

// World audits what a finished run left behind, down to the segments, and
// returns the findings that are more than information.
func World(ctx context.Context, program string, w *sim.World) ([]Finding, error) {
	objects, err := Bucket(w)
	if err != nil {
		return nil, err
	}
	r, err := Snapshot(ctx, program, objects, "--deep")
	if err != nil {
		return nil, err
	}
	// Formats it cannot read are findings and leave the audit incomplete.
	if bad := r.Bad(); len(bad) > 0 || r.Complete {
		return bad, nil
	}
	return nil, fmt.Errorf("the audit is incomplete: %s", r.Reason)
}

// Bucket is what a finished run left in its store, as a whole bucket. The
// cluster and the topics a run is configured with exist without records in
// the simulation, so theirs are filled in.
func Bucket(w *sim.World) (map[string][]byte, error) {
	objects, cfg := w.Store().Memory().Snapshot(), w.Config()
	created := env.Epoch.UnixMilli()
	if _, ok := objects[format.ClusterKey()]; !ok {
		raw, err := format.EncodeClusterInfo(&format.ClusterInfo{Format: format.ClusterFormat, Cluster: cfg.Cluster, CreatedMs: created})
		if err != nil {
			return nil, err
		}
		objects[format.ClusterKey()] = raw
	}
	rules := cfg.Writer.Producers.WithDefaults()
	for _, t := range cfg.Topics {
		key := format.TopicRevisionKey(t.Name, 1)
		if _, ok := objects[key]; ok {
			continue
		}
		sum := sha256.Sum256([]byte(t.Name))
		raw, err := format.EncodeTopicRevision(&format.TopicRevision{
			Format: format.TopicFormat, Cluster: cfg.Cluster, Topic: t.Name, TopicID: format.NewULID(uint64(created), [10]byte(sum[:10])), Rev: 1,
			Agent: "sim", CreatedMs: created, Partitions: t.Partitions, CGSize: max(t.CGSize, 1), MaxRecordBytes: topics.DefaultMaxRecordBytes,
			Producers: format.ProducerRules{Window: uint32(rules.Window), ExpiryMs: rules.ExpiryMs},
		})
		if err != nil {
			return nil, err
		}
		objects[key] = raw
	}
	return objects, nil
}

// WriteDir writes objects as a snapshot directory, which has to be empty.
func WriteDir(root string, objects map[string][]byte) error {
	if entries, err := os.ReadDir(root); err == nil && len(entries) > 0 {
		return fmt.Errorf("%s is not empty", root)
	}
	for _, key := range core.SortedKeys(objects) {
		if !filepath.IsLocal(key) {
			return fmt.Errorf("refusing to write key %q", key)
		}
		path := filepath.Join(root, filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, objects[key], 0o644); err != nil {
			return err
		}
	}
	return nil
}
