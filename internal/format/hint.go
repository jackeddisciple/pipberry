package format

import (
	"errors"
	"fmt"
)

const HintFormat = 1

var ErrInvalidHint = errors.New("format: invalid hint")

// Hint is cg/<cg>/hint.json: where a writer last saw the head. It is
// advisory only. Recovery may use HeadAtLeast to skip a LIST, and never
// takes ownership, epochs or offsets from it (ADR-013).
type Hint struct {
	Format      int    `json:"format"`
	Cluster     string `json:"cluster"`
	CG          string `json:"cg"`
	HeadAtLeast uint64 `json:"head_at_least"`
	// LatestCkpt is the newest checkpoint generation, or 0 for none.
	LatestCkpt uint64 `json:"latest_ckpt"`
	Epoch      uint64 `json:"epoch"`
	Owner      string `json:"owner"`
	UpdatedMs  int64  `json:"updated_ms"`
}

func EncodeHint(h *Hint) ([]byte, error) {
	if err := h.Validate(); err != nil {
		return nil, err
	}
	return MarshalCanonical(h)
}

func DecodeHint(b []byte) (*Hint, error) {
	var h Hint
	if err := decodeVersioned(b, "hint", HintFormat, &h); err != nil {
		return nil, err
	}
	if err := h.Validate(); err != nil {
		return nil, err
	}
	return &h, nil
}

func (h *Hint) Validate() error {
	if h.Format != HintFormat {
		return fmt.Errorf("%w: hint format %d", ErrUnsupportedFormat, h.Format)
	}
	for _, f := range []struct{ name, v string }{{"cluster", h.Cluster}, {"cg", h.CG}, {"owner", h.Owner}} {
		if err := ValidateID(f.v); err != nil {
			return fmt.Errorf("%w: %s: %w", ErrInvalidHint, f.name, err)
		}
	}
	switch {
	case h.HeadAtLeast == 0:
		return fmt.Errorf("%w: head_at_least must be at least 1", ErrInvalidHint)
	case h.LatestCkpt > h.HeadAtLeast:
		return fmt.Errorf("%w: latest_ckpt %d is past head_at_least %d", ErrInvalidHint, h.LatestCkpt, h.HeadAtLeast)
	case h.Epoch == 0:
		return fmt.Errorf("%w: epoch must be at least 1", ErrInvalidHint)
	case h.UpdatedMs < 0:
		return fmt.Errorf("%w: updated_ms is negative", ErrInvalidHint)
	}
	return nil
}
