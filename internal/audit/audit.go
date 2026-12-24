// Package audit runs pipberry-verify on simulated and real buckets. The
// verifier shares no code with the engine, so it is run as a program and
// not linked in.
package audit

import (
	"archive/tar"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/jackeddisciple/pipberry/internal/core"
	"github.com/jackeddisciple/pipberry/internal/core/producer"
	"github.com/jackeddisciple/pipberry/internal/core/topics"
	"github.com/jackeddisciple/pipberry/internal/env"
	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/sim"
	"github.com/jackeddisciple/pipberry/internal/store/s3"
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
	TookMs   int64  `json:"took_ms"`
	// ObjectsRead counts objects, Requests what was sent, retries included.
	ObjectsRead uint64  `json:"objects_read"`
	S3CostUSD   float64 `json:"s3_cost_usd"`
	Requests    struct {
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

// ReadReport reads what the verifier wrote with --report.
func ReadReport(path string) (*Report, []byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	var r Report
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, nil, fmt.Errorf("%s: %w", path, err)
	}
	return &r, raw, nil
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
	return run(ctx, exec.CommandContext(ctx, program, append([]string{target}, args...)...))
}

// Local audits a bucket of an S3 endpoint on this machine.
func Local(ctx context.Context, program string, c s3.Config, args ...string) (*Report, error) {
	return S3(ctx, program, c, false, args...)
}

// S3 audits a bucket of any S3 endpoint. One that is not on this machine
// may bill for it, which someone has to have allowed.
func S3(ctx context.Context, program string, c s3.Config, allowSpend bool, args ...string) (*Report, error) {
	target := []string{"s3://" + c.Bucket + "/" + c.Prefix}
	if c.Endpoint != "" {
		target = append(target, "--endpoint", c.Endpoint)
	}
	if c.Region != "" {
		target = append(target, "--region", c.Region)
	}
	switch {
	case s3.Local(c.Endpoint):
		target = append(target, "--path-style")
	case !allowSpend:
		return nil, fmt.Errorf("%s is not on this machine", cmp.Or(c.Endpoint, "AWS"))
	default:
		target = append(target, "--allow-spend", "--path-style="+strconv.FormatBool(c.PathStyle))
	}
	cmd := exec.CommandContext(ctx, program, append(target, args...)...)
	cmd.Env = append(os.Environ(), "PIPBERRY_S3_ACCESS_KEY="+c.AccessKey, "PIPBERRY_S3_SECRET_KEY="+c.SecretKey)
	return run(ctx, cmd)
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
	cmd := exec.CommandContext(ctx, program, append([]string{"-"}, args...)...)
	cmd.Stdin = &b
	return run(ctx, cmd)
}

func run(ctx context.Context, cmd *exec.Cmd) (*Report, error) {
	var stdout, stderr bytes.Buffer
	cmd.Args = append(cmd.Args, "--json")
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		return nil, err
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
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
	return objects, Complete(objects, cfg.Cluster, cfg.Writer.Producers, cfg.Topics...)
}

// Complete adds the cluster record and the first revision of each topic if
// they are missing, as an agent would have written them.
func Complete(objects map[string][]byte, cluster string, rules producer.Config, list ...sim.Topic) error {
	created := env.Epoch.UnixMilli()
	if _, ok := objects[format.ClusterKey()]; !ok {
		raw, err := format.EncodeClusterInfo(format.NewClusterInfo(cluster, created, 0))
		if err != nil {
			return err
		}
		objects[format.ClusterKey()] = raw
	}
	rules = rules.WithDefaults()
	for _, t := range list {
		key := format.TopicRevisionKey(t.Name, 1)
		if _, ok := objects[key]; ok {
			continue
		}
		sum := sha256.Sum256([]byte(t.Name))
		raw, err := format.EncodeTopicRevision(&format.TopicRevision{
			Format: format.TopicFormat, Cluster: cluster, Topic: t.Name, TopicID: format.NewULID(uint64(created), [10]byte(sum[:10])), Rev: 1,
			Agent: "sim", CreatedMs: created, Partitions: t.Partitions, CGSize: max(t.CGSize, 1), MaxRecordBytes: topics.DefaultMaxRecordBytes,
			Producers: format.ProducerRules{Window: uint32(rules.Window), ExpiryMs: rules.ExpiryMs},
		})
		if err != nil {
			return err
		}
		objects[key] = raw
	}
	return nil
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
