package server

import (
	pipberryv1 "github.com/jackeddisciple/pipberry/api/gen/pipberry/v1"
	"github.com/jackeddisciple/pipberry/internal/core"
)

// ResultOf maps a core code to the wire enum. The numbers are kept equal on
// purpose, and a test holds the two sets together.
func ResultOf(c core.Code) pipberryv1.Result {
	if !c.Valid() {
		return pipberryv1.Result_RESULT_UNSPECIFIED
	}
	return pipberryv1.Result(c)
}

// CodeOf maps a wire result back; unknown values give an invalid code.
func CodeOf(r pipberryv1.Result) core.Code {
	c := core.Code(r)
	if r < 0 || r > 255 || !c.Valid() {
		return 0
	}
	return c
}
