package pipberrylint

import (
	"go/ast"
	"go/token"
	"go/types"
	"strings"

	"golang.org/x/tools/go/analysis"
)

// Directive marks a map range whose result cannot depend on the order, for
// a reason written after it: //pipberry:orderless sums counts.
const Directive = "//pipberry:orderless"

const mapOrder = "map order changes from run to run: iterate core.SortedKeys(m), or mark the loop " + Directive + " with why order cannot matter"

func isMap(t types.Type) bool {
	_, ok := t.Underlying().(*types.Map)
	return ok
}

// orderless maps each line holding the directive to whether it gave a reason.
func orderless(fset *token.FileSet, f *ast.File) map[int]bool {
	lines := map[int]bool{}
	for _, g := range f.Comments {
		for _, c := range g.List {
			if rest, ok := strings.CutPrefix(c.Text, Directive); ok {
				lines[fset.Position(c.Pos()).Line] = strings.TrimSpace(rest) != ""
			}
		}
	}
	return lines
}

// checkMapRange allows a map range marked orderless on its line or the one
// above, one that only deletes from the map it ranges over, and one that
// only collects keys into a slice sorted by the very next statement.
func checkMapRange(pass *analysis.Pass, n *ast.RangeStmt, stack []ast.Node, directives map[int]bool) {
	line := pass.Fset.Position(n.Pos()).Line
	for _, l := range []int{line, line - 1} {
		if reason, ok := directives[l]; ok {
			if !reason {
				pass.Reportf(n.Pos(), "%s needs a reason after it", Directive)
			}
			return
		}
	}
	if onlyDeletes(pass, n) || collectsSorted(pass, n, stack) {
		return
	}
	pass.Reportf(n.Pos(), "%s", mapOrder)
}

func objectOf(pass *analysis.Pass, e ast.Expr) types.Object {
	if id, ok := ast.Unparen(e).(*ast.Ident); ok {
		return pass.TypesInfo.ObjectOf(id)
	}
	return nil
}

func isBuiltin(pass *analysis.Pass, call *ast.CallExpr, name string) bool {
	id, ok := ast.Unparen(call.Fun).(*ast.Ident)
	if !ok {
		return false
	}
	b, ok := pass.TypesInfo.Uses[id].(*types.Builtin)
	return ok && b.Name() == name
}

func onlyDeletes(pass *analysis.Pass, n *ast.RangeStmt) bool {
	m := objectOf(pass, n.X)
	if m == nil || len(n.Body.List) == 0 {
		return false
	}
	for _, st := range n.Body.List {
		es, ok := st.(*ast.ExprStmt)
		if !ok {
			return false
		}
		call, ok := es.X.(*ast.CallExpr)
		if !ok || !isBuiltin(pass, call, "delete") || objectOf(pass, call.Args[0]) != m {
			return false
		}
	}
	return true
}

func collectsSorted(pass *analysis.Pass, n *ast.RangeStmt, stack []ast.Node) bool {
	if len(n.Body.List) != 1 {
		return false
	}
	as, ok := n.Body.List[0].(*ast.AssignStmt)
	if !ok || len(as.Lhs) != 1 || len(as.Rhs) != 1 {
		return false
	}
	call, ok := as.Rhs[0].(*ast.CallExpr)
	if !ok || !isBuiltin(pass, call, "append") || len(call.Args) != 2 {
		return false
	}
	dst := objectOf(pass, as.Lhs[0])
	if dst == nil || objectOf(pass, call.Args[0]) != dst {
		return false
	}
	if v := objectOf(pass, call.Args[1]); v == nil || v != objectOf(pass, n.Key) && v != objectOf(pass, n.Value) {
		return false
	}
	next := nextStmt(n, stack)
	es, ok := next.(*ast.ExprStmt)
	if !ok {
		return false
	}
	sortCall, ok := es.X.(*ast.CallExpr)
	return ok && len(sortCall.Args) > 0 && isSort(pass, sortCall) && objectOf(pass, sortCall.Args[0]) == dst
}

// nextStmt is the statement after n in its block or case clause, if any.
func nextStmt(n ast.Stmt, stack []ast.Node) ast.Stmt {
	if len(stack) < 2 {
		return nil
	}
	var list []ast.Stmt
	switch p := stack[len(stack)-2].(type) {
	case *ast.BlockStmt:
		list = p.List
	case *ast.CaseClause:
		list = p.Body
	case *ast.CommClause:
		list = p.Body
	}
	for i, st := range list {
		if st == n && i+1 < len(list) {
			return list[i+1]
		}
	}
	return nil
}

var sorters = map[string]map[string]bool{
	"slices": {"Sort": true, "SortFunc": true, "SortStableFunc": true},
	"sort":   {"Sort": true, "Stable": true, "Slice": true, "SliceStable": true, "Strings": true, "Ints": true, "Float64s": true},
}

func pkgFunc(pass *analysis.Pass, call *ast.CallExpr) (pkg, name string) {
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return "", ""
	}
	fn, ok := pass.TypesInfo.Uses[sel.Sel].(*types.Func)
	if !ok || fn.Pkg() == nil {
		return "", ""
	}
	return fn.Pkg().Path(), fn.Name()
}

func isSort(pass *analysis.Pass, call *ast.CallExpr) bool {
	pkg, name := pkgFunc(pass, call)
	return sorters[pkg][name]
}

// checkMapsIter rejects maps.Keys, maps.Values and maps.All unless their
// sequence goes straight into slices.Sorted or its variants.
func checkMapsIter(pass *analysis.Pass, call *ast.CallExpr, stack []ast.Node) {
	pkg, name := pkgFunc(pass, call)
	if pkg != "maps" || name != "Keys" && name != "Values" && name != "All" {
		return
	}
	if len(stack) >= 2 {
		if outer, ok := stack[len(stack)-2].(*ast.CallExpr); ok {
			if p, n := pkgFunc(pass, outer); p == "slices" && (n == "Sorted" || n == "SortedFunc" || n == "SortedStableFunc") && len(outer.Args) > 0 && outer.Args[0] == call {
				return
			}
		}
	}
	pass.Reportf(call.Pos(), "maps.%s yields in map order, which changes from run to run: wrap it in slices.Sorted", name)
}
