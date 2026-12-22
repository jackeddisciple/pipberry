package format

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

const (
	HeartbeatFormat = 1
	MaxEndpointLen  = 512
)

var ErrInvalidHeartbeat = errors.New("format: invalid heartbeat")

// Heartbeat is agents/<agent>.json, overwritten every heartbeat interval.
// It is advisory: it decides who should own a group, and never who may
// write to one (ADR-035).
type Heartbeat struct {
	Format      int    `json:"format"`
	Cluster     string `json:"cluster"`
	Agent       string `json:"agent"`
	Incarnation string `json:"incarnation"`
	// Seq grows with every heartbeat of an incarnation. Observers judge an
	// agent by whether it changes, never by a timestamp.
	Seq uint64 `json:"seq"`
	// Endpoint is the base URL clients and other agents reach this agent at.
	Endpoint string `json:"endpoint,omitempty"`
	// Leaving marks an agent that is shutting down and wants no groups.
	Leaving bool `json:"leaving,omitempty"`
	// Owned are the groups the agent serves, ordered by name.
	Owned []OwnedGroup `json:"owned_groups,omitempty"`
}

type OwnedGroup struct {
	CG    string `json:"cg"`
	Epoch uint64 `json:"epoch"`
}

func EncodeHeartbeat(h *Heartbeat) ([]byte, error) {
	if err := h.Validate(); err != nil {
		return nil, err
	}
	return MarshalCanonical(h)
}

func DecodeHeartbeat(b []byte) (*Heartbeat, error) {
	var h Heartbeat
	if err := decodeVersioned(b, "heartbeat", &h); err != nil {
		return nil, err
	}
	if err := h.Validate(); err != nil {
		return nil, err
	}
	return &h, nil
}

func (h *Heartbeat) Validate() error {
	if h.Format != HeartbeatFormat {
		return fmt.Errorf("%w: heartbeat format %d", ErrUnsupportedFormat, h.Format)
	}
	for _, f := range []struct{ name, v string }{{"cluster", h.Cluster}, {"agent", h.Agent}} {
		if err := ValidateID(f.v); err != nil {
			return fmt.Errorf("%w: %s: %w", ErrInvalidHeartbeat, f.name, err)
		}
	}
	if err := ValidateULID(h.Incarnation); err != nil {
		return fmt.Errorf("%w: incarnation: %w", ErrInvalidHeartbeat, err)
	}
	if h.Seq == 0 {
		return fmt.Errorf("%w: seq must be at least 1", ErrInvalidHeartbeat)
	}
	if err := ValidateEndpoint(h.Endpoint); h.Endpoint != "" && err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidHeartbeat, err)
	}
	for i, g := range h.Owned {
		if err := ValidateID(g.CG); err != nil {
			return fmt.Errorf("%w: owned group: %w", ErrInvalidHeartbeat, err)
		}
		if g.Epoch == 0 {
			return fmt.Errorf("%w: %s: epoch must be at least 1", ErrInvalidHeartbeat, g.CG)
		}
		if i > 0 && h.Owned[i-1].CG >= g.CG {
			return fmt.Errorf("%w: owned groups are not strictly ordered at %s", ErrInvalidHeartbeat, g.CG)
		}
	}
	return nil
}

// ValidateEndpoint accepts scheme and host only, so an endpoint can neither
// carry credentials nor point somewhere inside another service.
func ValidateEndpoint(s string) error {
	u, err := url.Parse(s)
	switch {
	case len(s) > MaxEndpointLen:
		return fmt.Errorf("format: endpoint longer than %d bytes", MaxEndpointLen)
	case err != nil:
		return errors.New("format: endpoint is not a URL")
	case u.Scheme != "http" && u.Scheme != "https", u.Host == "", s != u.Scheme+"://"+u.Host:
		return fmt.Errorf("format: endpoint %q is not http(s)://host[:port]", u.Redacted())
	}
	return nil
}

func ParseAgentKey(key string) (string, error) {
	rest, ok := strings.CutPrefix(key, "agents/")
	id, isJSON := strings.CutSuffix(rest, ".json")
	if !ok || !isJSON || ValidateID(id) != nil {
		return "", fmt.Errorf("%w: %q", ErrInvalidKey, key)
	}
	return id, nil
}
