package policies

import (
	"strings"

	"github.com/jackeddisciple/pipberry/internal/format"
	"github.com/jackeddisciple/pipberry/internal/store"
)

const (
	bucket   = "pipberry-roles"
	prefix   = "prod/a"
	arn      = "arn:aws:iam::111122223333:role/"
	outside  = "prod/a-2/cluster.json"
	neighbor = "x"
)

var roles = []string{Agent, Collector, Verifier, Lab}

// keys has one of every kind there is, and two that are none of the
// cluster's business.
func keys() []string {
	own := []string{
		format.ClusterKey(), format.TopicRevisionKey("orders", 1), format.OffsetKey("billing", "orders", 0, 1), format.LogKey("orders.g0", 1),
		format.CheckpointKey("orders.g0", 1), format.HintKey("orders.g0"), format.AgentKey("agent-1"), format.SegmentKey(0, "agent-1", 1, "01"),
	}
	var out []string
	for _, k := range own {
		out = append(out, prefix+"/"+k)
	}
	return append(out, outside, neighbor)
}

type act string

const (
	read      act = "read"
	list      act = "list"
	create    act = "create if absent"
	swap      act = "overwrite if unchanged"
	overwrite act = "overwrite"
	remove    act = "delete"
	listAll   act = "list without a prefix"
	uploads   act = "list uploads"
	abort     act = "abort an upload"
)

var acts = []act{read, list, listAll, create, swap, overwrite, remove, uploads, abort}

// may is what every policy has to come down to. It goes by the same rules as
// the guard that agents and collectors have around their stores.
func may(provider, role string, a act, key string) bool {
	own, inside := strings.CutPrefix(key, prefix+"/")
	switch {
	case role == Lab:
		return true
	case a == uploads:
		return role == Collector // There is no condition on the prefix for this.
	case a == listAll:
		// To AWS a key that is not there is a 404 only for those who may list
		// the bucket, and that question comes without a prefix. Agents look for
		// the end of a log that way.
		return provider == "aws-s3"
	case !inside:
		return false
	case a == read || a == list:
		return true
	case a == create:
		return role == Agent
	case a == swap || a == overwrite:
		return role == Agent && (store.Mutable(own) || provider == "minio")
	case a == remove:
		return role == Collector && store.Collectable(own)
	default:
		return role == Collector
	}
}
