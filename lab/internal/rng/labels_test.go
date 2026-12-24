package rng

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestLabelsDiffer(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "labels.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]string{}
	ast.Inspect(file, func(n ast.Node) bool {
		v, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for i, name := range v.Names {
			lit, ok := v.Values[i].(*ast.BasicLit)
			if !ok {
				t.Fatalf("%s: not a literal", name)
			}
			text, err := strconv.Unquote(lit.Value)
			if err != nil || text == "" {
				t.Fatalf("%s: %v", name, err)
			}
			if other, taken := seen[text]; taken {
				t.Errorf("%s and %s are one label %q", other, name, text)
			}
			seen[text] = name.Name
		}
		return true
	})
	if len(seen) < 20 {
		t.Errorf("only %d labels read", len(seen))
	}
}

// No code of lab writes a label of its own: not as a string given to New, not
// as a conversion or a constant of the type.
func TestNoLabelsElsewhere(t *testing.T) {
	err := filepath.WalkDir("../..", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") ||
			filepath.Base(path) == "labels.go" {
			return err
		}
		set := token.NewFileSet()
		file, err := parser.ParseFile(set, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.CallExpr:
				f, ok := n.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				pkg, _ := f.X.(*ast.Ident)
				switch {
				case pkg != nil && pkg.Name == "rng" && f.Sel.Name == "Label":
					t.Errorf("%s: a label made here", set.Position(n.Pos()))
				case (pkg != nil && pkg.Name == "rng" && f.Sel.Name == "New") || f.Sel.Name == "effect":
					if _, literal := n.Args[0].(*ast.BasicLit); literal {
						t.Errorf("%s: a label written here", set.Position(n.Pos()))
					}
				}
			case *ast.ValueSpec:
				if s, ok := n.Type.(*ast.SelectorExpr); ok && s.Sel.Name == "Label" {
					t.Errorf("%s: a label declared here", set.Position(n.Pos()))
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
