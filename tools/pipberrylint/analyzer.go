package pipberrylint

import (
	"go/ast"
	"go/token"
	"go/types"
	"strconv"
	"strings"

	"golang.org/x/tools/go/analysis"
	"golang.org/x/tools/go/ast/inspector"
)

const module = "github.com/jackeddisciple/pipberry/"

// DefaultScope lists the package trees that must be deterministic.
var DefaultScope = module + "internal/core," + module + "internal/liveness," + module + "internal/check/refmodel," + module + "internal/check/history," + module + "internal/sim"

var Analyzer = &analysis.Analyzer{
	Name: "pipberrylint",
	Doc:  "reject clocks, global randomness, concurrency and I/O in deterministic packages; use env.Now, SetTimer effects, env.Rand and effects run by the driver",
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

// forbiddenImport explains why a deterministic package may not import path.
func forbiddenImport(path string) string {
	under := func(root string) bool { return path == root || strings.HasPrefix(path, root+"/") }
	switch {
	case path == "crypto/rand":
		return "crypto/rand is nondeterministic: use env.Rand()"
	case under("sync"):
		return path + " is a sync primitive: return effects and let the driver provide concurrency"
	case under("os"), path == "io/ioutil":
		return path + " does I/O: return effects and let the driver run them"
	case under("net"):
		return path + " does network I/O: return effects and let the driver run them"
	case path == "syscall", under("golang.org/x/sys"):
		return path + " calls the operating system: return effects and let the driver run them"
	case under("github.com/google/go-cmp"):
		return "go-cmp words a difference in one of two ways, by the second the process started in: write the words yourself"
	case path == "unsafe":
		return "unsafe can read memory layout and addresses, which differ between runs"
	}
	return ""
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

const concurrency = "the driver provides concurrency: return effects instead"

func isChan(t types.Type) bool {
	_, ok := t.Underlying().(*types.Chan)
	return ok
}

// run checks production files only: tests may seed their own generators,
// and the test main go test generates imports os.
func run(pass *analysis.Pass) (any, error) {
	if !inScope(pass.Pkg.Path()) || strings.HasSuffix(pass.Pkg.Path(), ".test") {
		return nil, nil
	}
	for _, f := range pass.Files {
		if strings.HasSuffix(pass.Fset.File(f.Pos()).Name(), "_test.go") {
			continue
		}
		for _, imp := range f.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			if why := forbiddenImport(p); why != "" {
				pass.Reportf(imp.Pos(), "%s", why)
			}
		}
		directives := orderless(pass.Fset, f)
		inspector.New([]*ast.File{f}).WithStack(nil, func(n ast.Node, push bool, stack []ast.Node) bool {
			if !push {
				return true
			}
			switch n := n.(type) {
			case *ast.GoStmt:
				pass.Reportf(n.Pos(), "go statements run in an order no seed controls: %s", concurrency)
			case *ast.ChanType:
				pass.Reportf(n.Pos(), "channels synchronize goroutines: %s", concurrency)
			case *ast.SelectStmt:
				pass.Reportf(n.Pos(), "select picks a ready case at random: %s", concurrency)
			case *ast.SendStmt:
				pass.Reportf(n.Pos(), "channel sends block on other goroutines: %s", concurrency)
			case *ast.UnaryExpr:
				if n.Op == token.ARROW {
					pass.Reportf(n.Pos(), "channel receives block on other goroutines: %s", concurrency)
				}
			case *ast.RangeStmt:
				t := pass.TypesInfo.TypeOf(n.X)
				switch {
				case t == nil:
				case isChan(t):
					pass.Reportf(n.Pos(), "ranging over a channel blocks on other goroutines: %s", concurrency)
				case isMap(t):
					checkMapRange(pass, n, stack, directives)
				}
			case *ast.CallExpr:
				checkMapsIter(pass, n, stack)
			case *ast.Ident:
				checkFunc(pass, n)
			}
			return true
		})
	}
	return nil, nil
}

func checkFunc(pass *analysis.Pass, id *ast.Ident) {
	fn, ok := pass.TypesInfo.Uses[id].(*types.Func)
	if !ok || fn.Pkg() == nil || fn.Type().(*types.Signature).Recv() != nil {
		return
	}
	switch fn.Pkg().Path() {
	case "time":
		if alt, bad := forbiddenTime[fn.Name()]; bad {
			pass.Reportf(id.Pos(), "time.%s depends on the real clock: use %s", fn.Name(), alt)
		}
	case "math/rand", "math/rand/v2", "crypto/rand":
		pass.Reportf(id.Pos(), "rand.%s uses randomness outside the environment: use env.Rand()", fn.Name())
	}
}
