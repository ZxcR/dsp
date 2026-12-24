package obs

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// A program that passes another name to Main or MainWith would read the settings of its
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
			if !ok || len(call.Args) == 0 {
				return true
			}
			if fun, ok := call.Fun.(*ast.SelectorExpr); !ok || (fun.Sel.Name != "Main" && fun.Sel.Name != "MainWith") {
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

// A service that imports the folder of a neighbor would, for example, apply the
// migrations of billing to the database of control.
func TestEveryServiceMigratesItsOwnDatabase(t *testing.T) {
	mains, err := filepath.Glob("../../services/*/main.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range mains {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		service := filepath.Base(filepath.Dir(path))
		var own []string
		for _, spec := range file.Imports {
			imported, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			if rest, ok := strings.CutPrefix(imported, "dsp-lab/services/"); ok {
				if !strings.HasPrefix(rest, service+"/") {
					t.Errorf("%s imports %s", path, imported)
				}
				own = append(own, rest)
			}
		}
		files, err := filepath.Glob(filepath.Join(filepath.Dir(path), "migrations", "*.sql"))
		if err != nil {
			t.Fatal(err)
		}
		if len(files) > 0 && !slices.Contains(own, service+"/migrations") {
			t.Errorf("%s has migrations but does not build them in", path)
		}
	}
}
