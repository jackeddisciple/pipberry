// Package policies has what a provider is told so that each role can do its
// part and nothing else.
package policies

import (
	"embed"
	"encoding/json"
	"fmt"
	"path"
	"slices"
	"strings"
)

// Lab has the run of a bucket that is there for tests. The others share the
// prefix of a cluster.
const (
	Agent     = "agent"
	Collector = "collector"
	Verifier  = "verifier"
	Lab       = "lab"
	// Bucket is no role. It holds for everybody who asks the bucket for
	// something, whatever their own policy says.
	Bucket = "bucket"
)

//go:embed minio/*.json aws-s3/*.json
var files embed.FS

// Names lists the policies there are for a provider.
func Names(provider string) []string {
	entries, _ := files.ReadDir(provider)
	var out []string
	for _, e := range entries {
		out = append(out, strings.TrimSuffix(e.Name(), ".json"))
	}
	return out
}

// For fills a policy in. collector is the ARN of the only one who may delete,
// which the policy of a bucket asks for.
func For(provider, name, bucket, prefix, collector string) (string, error) {
	names := Names(provider)
	switch {
	case len(names) == 0:
		return "", fmt.Errorf("there are no policies for %s", provider)
	case !slices.Contains(names, name):
		return "", fmt.Errorf("%s has policies for %s, not for %q", provider, strings.Join(names, ", "), name)
	case bucket == "":
		return "", fmt.Errorf("no bucket to write a policy for")
	case strings.ContainsAny(bucket+prefix, "*?$"):
		return "", fmt.Errorf("%s/%s would stand for more than itself in a policy", bucket, prefix)
	case name == Bucket && !strings.HasPrefix(collector, "arn:"):
		return "", fmt.Errorf("the policy of a bucket needs the ARN of the collector, not %q", collector)
	}
	raw, err := files.ReadFile(path.Join(provider, name+".json"))
	if err != nil {
		return "", err
	}
	if prefix = strings.Trim(prefix, "/"); prefix != "" {
		prefix += "/"
	}
	return strings.NewReplacer("BUCKET", quoted(bucket), "PREFIX/", quoted(prefix), "COLLECTOR", quoted(collector)).Replace(string(raw)), nil
}

func quoted(s string) string {
	b, _ := json.Marshal(s)
	return string(b[1 : len(b)-1])
}
