package pgstore

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	storagev1 "github.com/orka-agents/orka/pkg/storage/v1"
	"github.com/stretchr/testify/require"
)

// usesTx reports whether call is a method call on tx or passes tx on.
func usesTx(call *ast.CallExpr) bool {
	isTx := func(expr ast.Expr) bool {
		ident, ok := expr.(*ast.Ident)
		return ok && ident.Name == "tx"
	}
	if selector, ok := call.Fun.(*ast.SelectorExpr); ok && isTx(selector.X) {
		return true
	}
	return slices.ContainsFunc(call.Args, isTx)
}

// fencedWrites must name exactly the write methods whose body checks the
// Task data fence of its context holding the guards, and each of them must
// run that check before any statement of its own: startWrite sends the check
// ahead of the body.
func TestFencedWritesAreTheWritesThatCheckTheirFenceFirst(t *testing.T) {
	files := token.NewFileSet()
	sources, err := filepath.Glob("*.go")
	require.NoError(t, err)
	checking := map[string]bool{}
	for _, source := range sources {
		if strings.HasSuffix(source, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(files, source, nil, 0)
		require.NoError(t, err)
		ast.Inspect(file, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			name, ok := call.Fun.(*ast.Ident)
			if !ok || !strings.HasPrefix(name.Name, "writeOperation") || len(call.Args) < 3 {
				return true
			}
			literal, ok := call.Args[2].(*ast.BasicLit)
			if !ok {
				return true
			}
			method, err := strconv.Unquote(literal.Value)
			require.NoError(t, err)
			for _, arg := range call.Args[3:] {
				body, ok := arg.(*ast.FuncLit)
				if !ok {
					continue
				}
				var check token.Pos
				ast.Inspect(body, func(node ast.Node) bool {
					inner, ok := node.(*ast.CallExpr)
					if !ok || len(inner.Args) != 3 {
						return true
					}
					callee, isIdent := inner.Fun.(*ast.Ident)
					mode, isMode := inner.Args[2].(*ast.Ident)
					if isIdent && isMode && callee.Name == "checkContextFence" && mode.Name == "lockGuards" && !check.IsValid() {
						check = inner.Pos()
					}
					return true
				})
				if !check.IsValid() {
					continue
				}
				checking[method] = true
				ast.Inspect(body, func(node ast.Node) bool {
					inner, ok := node.(*ast.CallExpr)
					if ok && inner.Pos() < check && usesTx(inner) {
						t.Errorf("%s uses its transaction at %s, before it checks its Task data fence",
							method, files.Position(inner.Pos()))
					}
					return true
				})
			}
			return true
		})
	}
	require.Equal(t, slices.Sorted(maps.Keys(checking)), slices.Sorted(maps.Keys(fencedWrites)))
	for method := range fencedWrites {
		info, known := storagev1.LookupMethod(method)
		require.True(t, known && info.Kind == storagev1.MethodWrite, "%s is not a contract write method", method)
	}
}
