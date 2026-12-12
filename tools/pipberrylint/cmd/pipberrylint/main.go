// Command pipberrylint runs the determinism analyzer: pipberrylint ./...
package main

import (
	"golang.org/x/tools/go/analysis/singlechecker"

	"github.com/jackeddisciple/pipberry/tools/pipberrylint"
)

func main() { singlechecker.Main(pipberrylint.Analyzer) }
