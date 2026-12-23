package obs

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
)

// A program that passes another name to Main would read the settings of its
// neighbor and report itself as that service.
func TestEveryServiceRunsUnderItsFolderName(t *testing.T) {
	mains, err := filepath.Glob("../../services/*/main.go")
	if err != nil {
		t.Fatal(err)
	}
	if len(mains) != 8 {
		t.Fatalf("found %d services, want 8", len(mains))
	}
	for _, path := range mains {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || len(call.Args) != 1 {
				return true
			}
			if fun, ok := call.Fun.(*ast.SelectorExpr); !ok || fun.Sel.Name != "Main" {
				return true
			}
			if lit, ok := call.Args[0].(*ast.BasicLit); ok {
				name, err := strconv.Unquote(lit.Value)
				if err == nil {
					names = append(names, name)
				}
			}
			return true
		})
		want := filepath.Base(filepath.Dir(path))
		if !slices.Equal(names, []string{want}) {
			t.Errorf(`%s: Main is called with %q, want %q`, path, names, want)
		}
	}
}
