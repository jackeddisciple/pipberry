package memory

import "fmt"

// Profile selects the consistency semantics of a memory store. The broken
// profiles exist so the conformance suite and the simulator can prove they
// notice a store that violates the contract.
type Profile uint8

const (
	// S3Strong is linearizable per key with strong GET and LIST.
	S3Strong Profile = iota
	// ListLag delays LIST visibility of creates and deletes. GET stays
	// strong, so this profile is correct: it proves LIST is never trusted.
	ListLag
	// StaleGet hides recently created keys from GET and HEAD (violates C2).
	StaleGet
	// NonatomicCreate lets creates of one key inside the race window all
	// succeed (violates C1).
	NonatomicCreate
	// QuorumSkip stops evaluating preconditions while degraded, the MinIO
	// read-quorum bug class (violates C1 and C5 under quorum loss).
	QuorumSkip
)

var profileNames = [...]string{
	S3Strong:        "s3-strong",
	ListLag:         "list-lag",
	StaleGet:        "stale-get",
	NonatomicCreate: "nonatomic-create",
	QuorumSkip:      "quorum-skip",
}

func Profiles() []Profile { return []Profile{S3Strong, ListLag, StaleGet, NonatomicCreate, QuorumSkip} }

func (p Profile) String() string {
	if int(p) < len(profileNames) {
		return profileNames[p]
	}
	return fmt.Sprintf("profile(%d)", p)
}

// Broken profiles violate a required capability.
func (p Profile) Broken() bool { return p == StaleGet || p == NonatomicCreate || p == QuorumSkip }

func ParseProfile(name string) (Profile, error) {
	for _, p := range Profiles() {
		if p.String() == name {
			return p, nil
		}
	}
	return 0, fmt.Errorf("memory: unknown profile %q", name)
}
