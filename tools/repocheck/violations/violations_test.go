package violations

import (
	"bytes"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

const source = "../../.."

// repository is the copy that the tests break.
type repository struct{ dir string }

func command(t *testing.T, dir, name string, args ...string) string {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("%s %v: %v", name, args, err)
	}
	return string(out)
}

// copyRepository clones the history, which buf breaking needs, and lays the
// files of the working tree over it.
func copyRepository(t *testing.T) repository {
	t.Helper()
	src, err := filepath.Abs(source)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "repo")
	command(t, src, "git", "clone", "--quiet", "--no-hardlinks", src, dir)
	for name := range strings.SplitSeq(command(t, src, "git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"), "\x00") {
		if name == "" {
			continue
		}
		info, err := os.Lstat(filepath.Join(src, name))
		if os.IsNotExist(err) { // deleted in the working tree
			if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(src, name))
		if err != nil {
			t.Fatal(err)
		}
		write(t, filepath.Join(dir, name), data, info.Mode().Perm())
	}
	return repository{dir}
}

func write(t *testing.T, path string, data []byte, mode fs.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, mode); err != nil {
		t.Fatal(err)
	}
}

// keepBranches puts HEAD and the local main of the copy back when the test ends,
// whatever branch the repository under test is on, or none.
func (r repository) keepBranches(t *testing.T) {
	t.Helper()
	git := func(args ...string) string { return strings.TrimSpace(command(t, r.dir, "git", args...)) }
	head := git("rev-parse", "HEAD")
	branch := git("rev-parse", "--abbrev-ref", "HEAD") // "HEAD" when detached
	old := git("for-each-ref", "--format=%(objectname)", "refs/heads/main")
	t.Cleanup(func() {
		// Moving HEAD without touching the files.
		git("update-ref", "--no-deref", "HEAD", head)
		if old == "" {
			git("update-ref", "-d", "refs/heads/main")
		} else {
			git("update-ref", "refs/heads/main", old)
		}
		if branch != "HEAD" {
			git("symbolic-ref", "HEAD", "refs/heads/"+branch)
		}
		git("reset", "--quiet")
	})
}

// add writes new files and removes them when the test ends.
func (r repository) add(t *testing.T, files map[string]string) {
	t.Helper()
	for name, body := range files {
		path := filepath.Join(r.dir, name)
		if _, err := os.Lstat(path); err == nil {
			t.Fatalf("%s exists", name)
		}
		write(t, path, []byte(body), 0o644)
		t.Cleanup(func() {
			if err := os.Remove(path); err != nil {
				t.Error(err)
			}
		})
	}
}

// replace changes one place of a file and puts it back when the test ends.
func (r repository) replace(t *testing.T, name, old, new string) {
	t.Helper()
	path := filepath.Join(r.dir, name)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(data, []byte(old)) != 1 {
		t.Fatalf("%s: want %q once", name, old)
	}
	write(t, path, bytes.Replace(data, []byte(old), []byte(new), 1), 0o644)
	t.Cleanup(func() { write(t, path, data, 0o644) })
}

func (r repository) make(args ...string) (string, error) {
	cmd := exec.Command("make", append([]string{"--no-print-directory"}, args...)...)
	cmd.Dir = r.dir
	// The settings of the make that runs this test must not reach this one.
	for _, entry := range os.Environ() {
		switch name, _, _ := strings.Cut(entry, "="); name {
		case "MAKEFLAGS", "MFLAGS", "MAKELEVEL", "MAKEOVERRIDES", "SVC", "ENV_FILE", "STORES",
			// Of CI: the copy has its own history.
			"BUF_BREAKING_BEFORE", "GITHUB_REF":
		default:
			cmd.Env = append(cmd.Env, entry)
		}
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func (r repository) passes(t *testing.T, targets ...string) {
	t.Helper()
	if out, err := r.make(targets...); err != nil {
		t.Fatalf("make %v: %v\n%s", targets, err, out)
	}
}

// fails wants an error and every one of the reasons in the output: a reason is
// a line that has all of its parts.
func (r repository) fails(t *testing.T, reasons [][]string, targets ...string) string {
	t.Helper()
	out, err := r.make(targets...)
	if err == nil {
		t.Fatalf("make %v passed:\n%s", targets, out)
	}
	for _, parts := range reasons {
		found := false
		for line := range strings.Lines(out) {
			all := true
			for _, part := range parts {
				all = all && strings.Contains(line, part)
			}
			if all && !found {
				t.Log(strings.TrimSpace(line)) // shown by -v
				found = true
			}
		}
		if !found {
			t.Errorf("make %v: no line with %q in:\n%s", targets, parts, out)
		}
	}
	return out
}

func TestViolations(t *testing.T) {
	r := copyRepository(t)
	// The copy as it is passes, so every failure below is of the violation.
	r.passes(t, "lint", "boundaries-imports", "boundaries-buf-lint", "boundaries-buf-breaking")

	t.Run("foreign internal package", func(t *testing.T) {
		r.add(t, map[string]string{
			"services/bidder/internal/secret/secret.go": "package secret\n\nconst Value = 1\n",
			"services/tracker/bad.go":                   "package main\n\nimport _ \"dsp-lab/services/bidder/internal/secret\"\n",
		})
		r.fails(t, [][]string{{"use of internal package dsp-lab/services/bidder/internal/secret not allowed"}},
			"boundaries-imports")
	})

	t.Run("imports", func(t *testing.T) {
		imports := func(pkg, path string) string { return "package " + pkg + "\n\nimport _ \"" + path + "\"\n" }
		const (
			control = "dsp-lab/services/control/migrations"
			billing = "dsp-lab/services/billing/migrations"
			lab     = "dsp-lab/lab/migrations"
			common  = "dsp-lab/common" // shared code outside gen/ and platform/
		)
		files := map[string]string{
			"common/bridge.go": "package common\n\nimport _ \"" + control + "\"\n",
		}
		var reasons [][]string
		breach := func(file, pkg, path, rule string) {
			files[file] = imports(pkg, path)
			reasons = append(reasons, []string{file, "import '" + path + "' is not allowed from list '" + rule + "'"})
		}
		// Every service there is, not a list written here: each one needs a
		// rule that forbids all three.
		services, err := os.ReadDir(filepath.Join(r.dir, "services"))
		if err != nil || len(services) == 0 {
			t.Fatal("no services:", err)
		}
		for _, s := range services {
			name, neighbour := s.Name(), control
			if name == "control" {
				neighbour = billing
			}
			breach("services/"+name+"/bad_neighbour.go", "main", neighbour, name)
			breach("services/"+name+"/bad_lab.go", "main", lab, name)
			breach("services/"+name+"/bad_common.go", "main", common, name)
		}
		breach("services/trainer/bad_test.go", "main", lab, "trainer")
		breach("lab/bad_service.go", "main", control, "lab")
		breach("lab/internal/admin/bad_config.go", "admin", "dsp-lab/platform/config", "lab")
		breach("lab/internal/admin/bad_common.go", "admin", common, "lab")
		breach("platform/money/bad_import.go", "money", control, "shared")
		breach("platform/money/bad_common.go", "money", common, "shared")
		breach("gen/dsp/v1/bad_import.go", "dspv1", lab, "shared")
		// A generated file is under the same rules.
		breach("services/budgeter/bad_generated.go", "main", lab, "budgeter")
		files["services/budgeter/bad_generated.go"] = "// Code generated by hand. DO NOT EDIT.\n\n" +
			files["services/budgeter/bad_generated.go"]
		r.add(t, files)
		r.fails(t, reasons, "boundaries-imports")
	})

	t.Run("clock and sleep", func(t *testing.T) {
		r.add(t, map[string]string{
			"services/tracker/internal/bad/now.go":   "package bad\n\nimport \"time\"\n\nvar Clock = time.Now\n",
			"services/tracker/internal/bad/alias.go": "package bad\n\nimport tm \"time\"\n\nvar Age = tm.Since(tm.Time{})\n",
			"services/tracker/internal/bad/dot.go":   "package bad\n\nimport . \"time\"\n\nvar Left = Until(Time{})\n",
			"services/tracker/internal/bad/permit.go": "package bad\n\nimport \"time\"\n\n" +
				"var Permitted = time.Now //permit:time.Now\n",
			"services/tracker/internal/bad/main.go": "package bad\n\nimport \"time\"\n\nvar NotAProgram = time.Now\n",
			"lab/internal/admin/bad_now.go":         "package admin\n\nimport \"time\"\n\nvar badNow = time.Now\n\nvar _ = badNow\n",
			// Tests of services and lab may read the clock, but not sleep.
			"lab/internal/admin/fine_now_test.go": "package admin\n\nimport \"time\"\n\nvar _ = time.Now\n",
			"services/tracker/internal/bad/fine_now_test.go": "package bad\n\nimport \"time\"\n\n" +
				"var _, _, _ = time.Now, time.Since, time.Until\n",
			"services/tracker/internal/bad/sleep_test.go": "package bad\n\nimport \"time\"\n\nfunc init() { time.Sleep(0) }\n",
			"lab/internal/admin/bad_sleep_test.go":        "package admin\n\nimport \"time\"\n\nfunc init() { time.Sleep(0) }\n",
			// A name that only looks like a test file.
			"services/tracker/internal/bad/now_test_helper.go": "package bad\n\nimport \"time\"\n\nvar Helper = time.Now\n",
			"platform/money/bad_sleep_test.go":                 "package money\n\nimport \"time\"\n\nfunc init() { time.Sleep(0) }\n",
			// main.go may read the clock, but not sleep.
			"services/tracker/clock.go": "package main\n\nimport \"time\"\n\nvar _ = time.Now\n",
		})
		r.replace(t, "services/budgeter/main.go", `import "dsp-lab/platform/obs"`,
			"import (\n\t\"time\"\n\n\t\"dsp-lab/platform/obs\"\n)\n\nvar clock = time.Now\n\nfunc init() { time.Sleep(0); _ = clock }")
		var reasons [][]string
		for _, file := range []string{
			"services/tracker/internal/bad/now.go", "services/tracker/internal/bad/alias.go",
			"services/tracker/internal/bad/dot.go", "services/tracker/internal/bad/permit.go",
			"services/tracker/internal/bad/main.go", "services/tracker/clock.go",
			"lab/internal/admin/bad_now.go", "services/tracker/internal/bad/now_test_helper.go",
		} {
			reasons = append(reasons, []string{file, "clock-read:"})
		}
		reasons = append(reasons,
			[]string{"platform/money/bad_sleep_test.go", "sleep:"},
			[]string{"services/tracker/internal/bad/sleep_test.go", "sleep:"},
			[]string{"lab/internal/admin/bad_sleep_test.go", "sleep:"},
			[]string{"services/budgeter/main.go", "sleep:"})
		out := r.fails(t, reasons, "lint-go")
		if strings.Contains(out, "fine_now_test.go") {
			t.Error("a test may read the clock:\n" + out)
		}
		for line := range strings.Lines(out) {
			if strings.Contains(line, "services/budgeter/main.go") && strings.Contains(line, "clock-read:") {
				t.Error("main.go may hand time.Now to the clocks: " + line)
			}
		}
	})

	t.Run("floating point", func(t *testing.T) {
		billing := func(body string) string { return "package main\n\n" + body + "\n" }
		files := map[string]string{
			"services/billing/bad_literal.go": billing("var _ = 100 * 0.5"),
			"services/billing/bad_type.go":    billing("type badShare float32"),
			"services/billing/bad_field.go": billing("import \"dsp-lab/platform/config\"\n\n" +
				"func badField(c config.Budget) { _ = c.PacingStep }"),
			"services/billing/bad_list.go": billing("import \"dsp-lab/platform/config\"\n\n" +
				"func badList(c config.Budget) int { return len(c.DayCurve) }"),
			"services/billing/bad_math.go":                  billing("import \"math\"\n\nvar _ = math.Sqrt(4)"),
			"services/billing/bad_const.go":                 billing("import \"math\"\n\nconst badScale = math.Pi"),
			"services/billing/bad_complex.go":               billing("var _ = complex(1, 2)"),
			"services/billing/bad_parse.go":                 billing("import \"strconv\"\n\nvar _, _ = strconv.ParseFloat(\"1\", 64)"),
			"services/billing/bad_big.go":                   billing("import \"math/big\"\n\nvar _ = new(big.Float)"),
			"services/budgeter/internal/bad.go":             "package internal\n\nconst Share = .25\n",
			"platform/token/bad_float.go":                   "package token\n\nvar badShare = 1e-1\n\nvar _ = badShare\n",
			"platform/money/bad_float.go":                   "package money\n\nfunc badRatio(a, b int64) int64 { return int64(float64(a) / float64(b)) }\n",
			"services/bidder/internal/openrtb/bad_float.go": "package openrtb\n\nconst badShare = 0.5\n",
			"services/bidder/internal/engine/bad_float.go":  "package engine\n\nconst badShare = 0.5\n",
			"services/bidder/internal/lease/bad_float.go":   "package lease\n\nconst badShare = 0.5\n",
			"lab/internal/auction/bad_float.go":             "package auction\n\nconst badShare = 0.5\n",
			"lab/internal/answer/bad_float.go":              "package answer\n\nfunc badPrice(p float64) int64 { return int64(p) }\n",
			// Tests compare with fractions.
			"services/billing/fine_test.go": billing("var _ = 0.5"),
		}
		var reasons [][]string
		for file := range files {
			if !strings.HasSuffix(file, "_test.go") {
				reasons = append(reasons, []string{file + ":", "floating point is forbidden in money code"})
			}
		}
		r.add(t, files)
		if out := r.fails(t, reasons, "lint-own"); strings.Contains(out, "fine_test.go") {
			t.Error("a test file was checked:\n" + out)
		}
	})

	t.Run("nolint", func(t *testing.T) {
		use := func(name, comment string) string {
			return "package bad\n\nimport \"time\"\n\nvar " + name + " = time.Now " + comment + "\n"
		}
		files := map[string]string{
			"services/tracker/internal/bad/named.go": use("A", "//nolint:forbidigo // no"),
			"services/tracker/internal/bad/bare.go":  use("B", "//nolint"),
			"services/tracker/internal/bad/all.go":   use("C", "// nolint: all"),
			"services/tracker/internal/bad/list.go":  use("D", "//nolint:errcheck,depguard"),
			"services/tracker/internal/bad/four.go":  use("E", "////nolint"),
			"services/tracker/internal/bad/twice.go": use("F", "// //nolint"),
			"services/tracker/internal/bad/space.go": use("G", "//nolint :errcheck"),
		}
		var reasons [][]string
		for file := range files {
			reasons = append(reasons, []string{file, "nolint may not switch off"})
		}
		r.add(t, files)
		r.fails(t, reasons, "lint-own")
	})

	// The float check would not see such a file at all.
	t.Run("file excluded by a build tag", func(t *testing.T) {
		r.add(t, map[string]string{
			"services/billing/bad_tag.go": "//go:build never\n\npackage main\n\nvar _ = 0.5\n",
		})
		r.fails(t, [][]string{{"services/billing/bad_tag.go", "excluded by a build constraint"}}, "lint-own")
	})

	t.Run("service without a rule", func(t *testing.T) {
		r.add(t, map[string]string{"services/reporter/main.go": "package main\n\nfunc main() {}\n"})
		r.fails(t, [][]string{{"service reporter has no import rule"}}, "lint-own")
	})

	t.Run("broken workflow", func(t *testing.T) {
		r.passes(t, "lint-ci")
		r.add(t, map[string]string{".github/workflows/bad.yml": "name: bad\non: push\njobs:\n  a:\n" +
			"    runs-on: ubuntu-24.04\n    needs: missing\n    steps:\n      - run: echo ${{ github.unknown }}\n"})
		r.fails(t, [][]string{{"bad.yml", `job "a" needs job "missing"`}, {"bad.yml", `property "unknown" is not defined`}},
			"lint-ci")
	})

	const events = "api/proto/dsp/v1/events.proto"
	t.Run("deleted protobuf field", func(t *testing.T) {
		r.replace(t, events, "string domain = 19;", "reserved 19;\n  reserved \"domain\";")
		r.fails(t, [][]string{{events, `Previously present field "19"`, `"BidLog" was deleted`}}, "boundaries-buf-breaking")
	})
	t.Run("renumbered protobuf field", func(t *testing.T) {
		r.replace(t, events, "uint32 width = 24;", "uint32 width = 30;")
		r.fails(t, [][]string{{events, `Previously present field "24"`, `"BidLog" was deleted`}}, "boundaries-buf-breaking")
	})

	// Once main has the contracts, they are compared with it and not with the
	// first commit.
	t.Run("main has the contracts", func(t *testing.T) {
		const ref = "refs/remotes/origin/main"
		old := strings.TrimSpace(command(t, r.dir, "git", "for-each-ref", "--format=%(objectname)", ref))
		command(t, r.dir, "git", "update-ref", ref, "HEAD")
		// A local main, there if the repository under test is on it, would be
		// compared first: only origin/main is to have the contracts.
		r.keepBranches(t)
		command(t, r.dir, "git", "checkout", "--quiet", "--detach")
		command(t, r.dir, "git", "update-ref", "-d", "refs/heads/main")
		t.Cleanup(func() {
			if old == "" {
				command(t, r.dir, "git", "update-ref", "-d", ref)
			} else {
				command(t, r.dir, "git", "update-ref", ref, old)
			}
		})
		r.replace(t, events, "string domain = 19;", "")
		r.fails(t, [][]string{{"buf breaking: against " + ref}, {`Previously present field "19"`}}, "boundaries-buf-breaking")
	})

	// The commit on main itself, where comparing with main compares it with
	// itself. More states of main are in breaking_test.go.
	t.Run("deleted protobuf field committed on main", func(t *testing.T) {
		r.keepBranches(t)
		r.replace(t, events, "string domain = 19;", "")
		command(t, r.dir, "git", "checkout", "--quiet", "-B", "main")
		command(t, r.dir, "git", "-c", "user.name=t", "-c", "user.email=t@example.invalid",
			"commit", "--quiet", "--message=delete", "--", events)
		r.fails(t, [][]string{{events, `Previously present field "19"`, `"BidLog" was deleted`}}, "boundaries-buf-breaking")
	})

	t.Run("shallow clone without the history", func(t *testing.T) {
		head := command(t, r.dir, "git", "rev-parse", "HEAD")
		r.add(t, map[string]string{".git/shallow": head})
		refs := command(t, r.dir, "git", "for-each-ref", "--format=%(refname)", "refs/heads/main", "refs/remotes/origin/main")
		for _, ref := range strings.Fields(refs) {
			if exec.Command("git", "-C", r.dir, "cat-file", "-e", ref+":api/proto").Run() == nil {
				t.Skip(ref + " has the contracts: no history is needed")
			}
		}
		r.fails(t, [][]string{{"buf breaking:", "the clone is shallow"}}, "boundaries-buf-breaking")
	})

	// One run for both: each line names its own violation.
	t.Run("a right too many in ClickHouse and Redis", func(t *testing.T) {
		if testing.Short() {
			t.Skip("needs Docker; skipped by -short")
		}
		const grant = "<query>GRANT ALL ON analytics.*</query>"
		r.replace(t, "deploy/compose/clickhouse/users.xml", grant, grant+"<query>GRANT INSERT ON truth.*</query>")
		r.replace(t, "deploy/compose/redis/start.sh", "user default off\n",
			"user default off\nuser extra on nopass ~* &* +@all\n")
		r.fails(t, [][]string{
			{"FAIL clickhouse: all users and grants: not expected: GRANT INSERT ON truth.* TO analytics"},
			{"FAIL redis: all users and rules: not expected: user extra on nopass ~* &* +@all"},
		}, "boundaries-db", "STORES=clickhouse redis")
	})

	t.Run("billing enters control", func(t *testing.T) {
		if testing.Short() {
			t.Skip("needs Docker; skipped by -short")
		}
		r.replace(t, "deploy/compose/postgres/init.sh", "GRANT CONNECT ON DATABASE control, billing TO lab;",
			"GRANT CONNECT ON DATABASE control, billing TO lab;\nGRANT CONNECT ON DATABASE control TO billing;")
		r.fails(t, [][]string{{"FAIL pg: billing cannot enter control"}}, "boundaries-db", "STORES=postgres")
	})
}
