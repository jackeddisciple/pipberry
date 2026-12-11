// Package verifier audits a Pipberry bucket from storage alone. It is a separate
// module with its own decoders and must never import the engine.
package verifier

// ExitCode is a process exit code of pipberry-verify.
type ExitCode int

const (
	ExitOK         ExitCode = 0 // no errors
	ExitErrors     ExitCode = 1 // one or more errors
	ExitWarnings   ExitCode = 2 // warnings only, in strict mode
	ExitIncomplete ExitCode = 3 // audit could not complete
)
