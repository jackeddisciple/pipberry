// Package scenarios embeds the simulation scenario catalog, one YAML file
// per scenario, so every build carries the scenarios it was tested with.
package scenarios

import "embed"

//go:embed *.yaml
var FS embed.FS
