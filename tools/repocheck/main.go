// Command repocheck holds the rules of the repository that golangci-lint cannot
// express (docs/decisions/008-checks.md):
//
//   - no floating point in the code that handles money (TZ 4, I7), by types;
//   - no nolint directive that could switch off the import and clock rules;
//   - every service has its own import rule in .golangci.yml.
//
// It is a module of its own, apart from the dependencies of the other tools:
//
//	go -C tools/repocheck run . -root ../..
package main

import (
	"cmp"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"golang.org/x/tools/go/packages"
)

// moneyPackages keep money: no fractions outside their tests.
var moneyPackages = []string{
	"./platform/money/...", "./platform/token/...", "./services/budgeter/...", "./services/billing/...",
	"./services/bidder/internal/openrtb/...", "./services/bidder/internal/engine/...",
	"./services/bidder/internal/lease/...",
	"./services/control/internal/catalog/...", "./services/control/internal/journal/...",
	"./lab/internal/answer/...", "./lab/internal/auction/...",
}

func main() {
	root := flag.String("root", "../..", "root of the repository")
	flag.Parse()
	var found []string
	for _, check := range []func(string) ([]string, error){floats, directives, serviceRules} {
		problems, err := check(*root)
		if err != nil {
			fmt.Fprintln(os.Stderr, "repocheck:", err)
			os.Exit(2)
		}
		found = append(found, problems...)
	}
	for _, p := range found {
		fmt.Println(p)
	}
	if len(found) > 0 {
		os.Exit(1)
	}
}

// floats reports every expression, declaration and literal of a fractional type
// in the money packages.
func floats(root string) ([]string, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	pkgs, err := packages.Load(&packages.Config{
		Mode: packages.NeedName | packages.NeedFiles | packages.NeedCompiledGoFiles | packages.NeedImports |
			packages.NeedSyntax | packages.NeedTypes | packages.NeedTypesInfo,
		Dir: root,
	}, moneyPackages...)
	if err != nil {
		return nil, err
	}
	// A pattern that matches nothing gives no package: the check must not pass
	// silently after a folder is renamed.
	for _, pattern := range moneyPackages {
		dir := filepath.Join(root, strings.TrimSuffix(pattern, "/..."))
		if !slices.ContainsFunc(pkgs, func(p *packages.Package) bool {
			return len(p.GoFiles) > 0 && within(dir, p.GoFiles[0])
		}) {
			return nil, fmt.Errorf("no Go package in %s", pattern)
		}
	}

	lines := map[string]token.Position{}
	messages := map[string]string{}
	var problems []string
	for _, pkg := range pkgs {
		if len(pkg.Errors) > 0 {
			return nil, fmt.Errorf("cannot check %s: %v", pkg.PkgPath, pkg.Errors[0])
		}
		// A file left out by a build constraint would not be checked at all.
		for _, f := range pkg.IgnoredFiles {
			if strings.HasSuffix(f, ".go") && !strings.HasSuffix(f, "_test.go") {
				problems = append(problems, relative(root, f)+": excluded by a build constraint, floating point cannot be checked")
			}
		}
		report := func(node ast.Node, what string) {
			pos := pkg.Fset.Position(node.Pos())
			key := fmt.Sprintf("%s:%06d", relative(root, pos.Filename), pos.Line)
			if _, seen := lines[key]; !seen {
				lines[key] = pos
				messages[key] = fmt.Sprintf("%s:%d:%d: floating point is forbidden in money code: %s",
					relative(root, pos.Filename), pos.Line, pos.Column, what)
			}
		}
		for _, file := range pkg.Syntax {
			ast.Inspect(file, func(n ast.Node) bool {
				if lit, ok := n.(*ast.BasicLit); ok && (lit.Kind == token.FLOAT || lit.Kind == token.IMAG) {
					report(lit, "literal "+lit.Value)
				}
				expr, ok := n.(ast.Expr)
				if !ok {
					return true
				}
				var t types.Type
				if id, ok := n.(*ast.Ident); ok {
					if obj := pkg.TypesInfo.ObjectOf(id); obj != nil {
						t = obj.Type()
					}
				}
				if tv, ok := pkg.TypesInfo.Types[expr]; t == nil && ok {
					t = tv.Type
				}
				if t != nil && fractional(t, map[types.Type]bool{}) {
					report(expr, types.ExprString(expr)+" of type "+t.String())
				}
				return true
			})
		}
	}
	keys := make([]string, 0, len(messages))
	for key := range messages {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, cmp.Compare[string])
	for _, key := range keys {
		problems = append(problems, messages[key])
	}
	return problems, nil
}

// fractional tells whether a value of the type is, contains, takes or returns a
// fraction. A named struct is not opened: the settings may be passed around,
// their fractional fields may not be read.
func fractional(t types.Type, seen map[types.Type]bool) bool {
	t = types.Unalias(t)
	if seen[t] {
		return false
	}
	seen[t] = true
	in := func(ts ...types.Type) bool {
		return slices.ContainsFunc(ts, func(t types.Type) bool { return fractional(t, seen) })
	}
	switch t := t.(type) {
	case *types.Basic:
		return t.Info()&(types.IsFloat|types.IsComplex) != 0
	case *types.Named:
		if obj := t.Obj(); obj.Pkg() != nil && obj.Pkg().Path() == "math/big" && obj.Name() == "Float" {
			return true
		}
		for arg := range t.TypeArgs().Types() {
			if in(arg) {
				return true
			}
		}
		switch t.Underlying().(type) {
		case *types.Struct, *types.Interface:
			return false
		}
		return in(t.Underlying())
	case *types.Pointer:
		return in(t.Elem())
	case *types.Slice:
		return in(t.Elem())
	case *types.Array:
		return in(t.Elem())
	case *types.Chan:
		return in(t.Elem())
	case *types.Map:
		return in(t.Key(), t.Elem())
	case *types.Signature:
		return in(t.Params(), t.Results())
	case *types.Tuple:
		for v := range t.Variables() {
			if in(v.Type()) {
				return true
			}
		}
	case *types.Struct:
		for f := range t.Fields() {
			if in(f.Type()) {
				return true
			}
		}
	}
	return false
}

// protected are the linters whose findings may not be silenced.
var protected = []string{"", "all", "depguard", "forbidigo"}

// directives reports nolint comments that cover a protected linter.
func directives(root string) ([]string, error) {
	var problems []string
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && (strings.HasPrefix(d.Name(), ".") || d.Name() == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
		if err != nil {
			return err
		}
		for _, group := range file.Comments {
			for _, c := range group.List {
				if silences(c.Text) {
					pos := fset.Position(c.Pos())
					problems = append(problems, fmt.Sprintf("%s:%d: nolint may not switch off depguard or forbidigo: %s",
						relative(root, path), pos.Line, c.Text))
				}
			}
		}
		return nil
	})
	return problems, err
}

// directive is what golangci-lint takes for a nolint comment, once the slashes
// and blanks in front are cut off (pkg/result/processors/nolint_filter.go of
// v2.16.0). Tabs and capitals are accepted here too: stricter than the linter.
var directive = regexp.MustCompile(`^(?i:nolint)(\s|:|$)`)

// silences tells whether a comment is a nolint directive that covers a
// protected linter. It reads the comment as golangci-lint does: "////nolint"
// and "// //nolint" count, and whatever does not go on with exactly "nolint:"
// switches every linter off.
func silences(comment string) bool {
	if !strings.HasPrefix(comment, "//") {
		return false
	}
	text := strings.TrimLeft(comment, "/ \t")
	if !directive.MatchString(text) {
		return false
	}
	if !strings.HasPrefix(text, "nolint:") || strings.HasPrefix(text, "nolint:all") {
		return true
	}
	text, _, _ = strings.Cut(text, "//")
	for name := range strings.SplitSeq(strings.TrimPrefix(text, "nolint:"), ",") {
		first := ""
		if fields := strings.Fields(strings.ToLower(name)); len(fields) > 0 {
			first = fields[0]
		}
		if slices.Contains(protected, first) {
			return true
		}
	}
	return false
}

// serviceRules reports a service that .golangci.yml does not keep apart from
// the others: depguard needs one rule for each.
func serviceRules(root string) ([]string, error) {
	config, err := os.ReadFile(filepath.Join(root, ".golangci.yml"))
	if err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(filepath.Join(root, "services"))
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 {
		return nil, errors.New("no services")
	}
	var problems []string
	for _, e := range entries {
		name := e.Name()
		for _, want := range []string{"/services/" + name + "/**", "dsp-lab/services/" + name + "/"} {
			if e.IsDir() && !strings.Contains(string(config), want) {
				problems = append(problems, fmt.Sprintf(".golangci.yml: service %s has no import rule with %q", name, want))
				break
			}
		}
	}
	return problems, nil
}

func within(dir, file string) bool {
	rel, err := filepath.Rel(dir, file)
	return err == nil && filepath.IsLocal(rel)
}

func relative(root, path string) string {
	if rel, err := filepath.Rel(root, path); err == nil {
		return rel
	}
	return path
}
