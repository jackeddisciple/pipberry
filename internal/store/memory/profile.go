package memory

import "fmt"

// Profile selects the consistency semantics of a memory store.
type Profile uint8

const (
	// S3Strong is linearizable per key with strong GET and LIST.
	S3Strong Profile = iota
)

var profileNames = [...]string{S3Strong: "s3-strong"}

func Profiles() []Profile { return []Profile{S3Strong} }

func (p Profile) String() string {
	if int(p) < len(profileNames) {
		return profileNames[p]
	}
	return fmt.Sprintf("profile(%d)", p)
}

func ParseProfile(name string) (Profile, error) {
	for _, p := range Profiles() {
		if p.String() == name {
			return p, nil
		}
	}
	return 0, fmt.Errorf("memory: unknown profile %q", name)
}
