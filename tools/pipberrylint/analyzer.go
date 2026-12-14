package pipberrylint

import (
	"go/ast"
	"go/types"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
)

const module = "github.com/jackeddisciple/pipberry/"

// DefaultScope lists the package trees that must be deterministic.
var DefaultScope = module + "internal/core," + module + "internal/check/refmodel," + module + "internal/sim"

var Analyzer = &analysis.Analyzer{
	Name: "pipberrylint",
	Doc:  "reject clock reads and global randomness in deterministic packages; use env.Now, SetTimer effects and env.Rand",
	Run:  run,
}

var scope string

func init() {
	Analyzer.Flags.StringVar(&scope, "scope", DefaultScope, "comma separated package trees to check")
}

var forbiddenTime = map[string]string{
	"Now":       "env.Now()",
	"Since":     "env.Now()",
	"Until":     "env.Now()",
	"Sleep":     "a SetTimer effect",
	"After":     "a SetTimer effect",
	"AfterFunc": "a SetTimer effect",
	"Tick":      "a SetTimer effect",
	"NewTimer":  "a SetTimer effect",
	"NewTicker": "a SetTimer effect",
}

func inScope(path string) bool {
	for root := range strings.SplitSeq(scope, ",") {
		root = strings.TrimSpace(root)
		if root != "" && (path == root || strings.HasPrefix(path, root+"/")) {
			return true
		}
	}
	return false
}

// run checks production files only: tests may seed their own generators.
func run(pass *analysis.Pass) (any, error) {
	if !inScope(pass.Pkg.Path()) {
		return nil, nil
	}
	for _, f := range pass.Files {
		if strings.HasSuffix(pass.Fset.File(f.Pos()).Name(), "_test.go") {
			continue
		}
		for _, imp := range f.Imports {
			if p, _ := strconv.Unquote(imp.Path.Value); p == "crypto/rand" {
				pass.Reportf(imp.Pos(), "crypto/rand is nondeterministic: use env.Rand()")
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			id, ok := n.(*ast.Ident)
			if !ok {
				return true
			}
			fn, ok := pass.TypesInfo.Uses[id].(*types.Func)
			if !ok || fn.Pkg() == nil || fn.Type().(*types.Signature).Recv() != nil {
				return true
			}
			switch fn.Pkg().Path() {
			case "time":
				if alt, bad := forbiddenTime[fn.Name()]; bad {
					pass.Reportf(id.Pos(), "time.%s depends on the real clock: use %s", fn.Name(), alt)
				}
			case "math/rand", "math/rand/v2", "crypto/rand":
				pass.Reportf(id.Pos(), "rand.%s uses randomness outside the environment: use env.Rand()", fn.Name())
			}
			return true
		})
	}
	return nil, nil
}
