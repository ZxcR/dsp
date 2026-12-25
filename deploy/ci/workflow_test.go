// Package ci_test checks the workflows of GitHub against the rules of
// docs/decisions/009-ci.md. actionlint (make lint-ci) checks their syntax.
package ci_test

import (
	"bytes"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

// These structures name every key a workflow may have: any other, such as
// "shell" or "defaults", is refused.
type step struct {
	Uses string            `yaml:"uses"`
	Run  string            `yaml:"run"`
	With map[string]string `yaml:"with"`
	Env  map[string]string `yaml:"env"`
	If   *string           `yaml:"if"`
}

type workflow struct {
	Name        string            `yaml:"name"`
	On          map[string]any    `yaml:"on"`
	Permissions map[string]string `yaml:"permissions"`
	Concurrency any               `yaml:"concurrency"`
	Jobs        map[string]struct {
		RunsOn      string            `yaml:"runs-on"`
		Timeout     int               `yaml:"timeout-minutes"`
		Permissions any               `yaml:"permissions"`
		Uses        string            `yaml:"uses"`
		Env         map[string]string `yaml:"env"`
		Steps       []step            `yaml:"steps"`
	} `yaml:"jobs"`
}

var (
	// A full hash of a commit, and the version it stands for in a comment.
	pinned  = regexp.MustCompile(`^\s*(- )?uses: [\w.-]+/[\w./-]+@[0-9a-f]{40} # v\d+\.\d+\.\d+$`)
	usesKey = regexp.MustCompile(`(^|[{,]|-\s)\s*["']?uses["']?\s*:`)
	// One call of make with its targets and variables, and nothing else.
	makeCall = regexp.MustCompile(`^make( [a-z][a-z0-9-]*| [A-Z_]+=("\$RUNNER_TEMP/[a-z]+"|[a-z0-9]+))+$`)
	// Words that would hide a failure, reach for secrets or write.
	forbidden = regexp.MustCompile(`continue-on-error|secrets\b|github\.token|GITHUB_TOKEN|[\w-]+:\s*write\b|write-all|\bretry\b`)
)

// The only steps that may run on a condition; every other step and every job
// runs, or the run fails.
var conditions = map[string]string{
	`make diag DIAG_FILE="$RUNNER_TEMP/diag"`: "failure()",
	"make down VOLUMES=1":                     "always()",
	uploadArtifact:                            "failure()",
}

// uploadArtifact is the key of that action in conditions.
const uploadArtifact = "actions/upload-artifact"

// problems returns what breaks the rules in one workflow.
func problems(data []byte) []string {
	var found []string
	add := func(format string, args ...any) { found = append(found, fmt.Sprintf(format, args...)) }
	var w workflow
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	// The rest of the file is still decoded and checked.
	if err := decoder.Decode(&w); err != nil {
		add("%v", err)
	}
	for n, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		if usesKey.MatchString(line) && !pinned.MatchString(line) {
			add("line %d: the action is not pinned to a commit with its version: %s", n+1, strings.TrimSpace(line))
		}
		if m := forbidden.FindString(line); m != "" {
			add("line %d: %q is not allowed", n+1, m)
		}
	}
	if len(w.Permissions) != 1 || w.Permissions["contents"] != "read" {
		add("permissions must be contents: read, got %v", w.Permissions)
	}
	if w.Concurrency != nil {
		add("concurrency would cancel or delay the runs of earlier commits")
	}
	push, _ := w.On["push"].(map[string]any)
	if len(w.On) != 1 || len(push) != 1 || fmt.Sprint(push["branches"]) != "[**]" {
		add("want a run on a push to every branch and nothing else, got %v", w.On)
	}
	if len(w.Jobs) == 0 {
		add("no jobs")
	}
	for _, name := range slices.Sorted(maps.Keys(w.Jobs)) {
		job := w.Jobs[name]
		if !regexp.MustCompile(`^ubuntu-\d\d\.\d\d$`).MatchString(job.RunsOn) {
			add("%s: the image of the machine is not a version: %q", name, job.RunsOn)
		}
		if job.Timeout <= 0 || job.Timeout > 60 {
			add("%s: timeout-minutes %d", name, job.Timeout)
		}
		if job.Permissions != nil || job.Uses != "" {
			add("%s: no permissions of its own and no reusable workflow", name)
		}
		for _, s := range job.Steps {
			key := s.Run
			if action, _, ok := strings.Cut(s.Uses, "@"); ok && action == uploadArtifact {
				key = action
			}
			if s.If != nil && (conditions[key] == "" || *s.If != conditions[key]) {
				add("%s: the step %q may not have if: %s", name, s.Run+s.Uses, *s.If)
			}
			if key == uploadArtifact && s.If == nil {
				add("%s: an artifact is kept only after a failure", name)
			}
			if s.Run != "" && !makeCall.MatchString(s.Run) {
				add("%s: a step calls a target of the Makefile, got %q", name, s.Run)
			}
			if strings.HasPrefix(s.Uses, "actions/checkout@") && s.With["persist-credentials"] != "false" {
				add("%s: checkout keeps the token", name)
			}
		}
	}
	return found
}

func TestWorkflows(t *testing.T) {
	files, err := filepath.Glob("../../.github/workflows/*.y*ml")
	if err != nil || len(files) == 0 {
		t.Fatalf("no workflows: %v", err)
	}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range problems(data) {
			t.Errorf("%s: %s", filepath.Base(file), p)
		}
	}
}

// What TZ 12 and the task ask of CI is run, each target in the workflow.
func TestTargetsOfCI(t *testing.T) {
	data, err := os.ReadFile("../../.github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	var w workflow
	if err := yaml.Unmarshal(data, &w); err != nil {
		t.Fatal(err)
	}
	run := func(job string) (all []string) {
		for _, s := range w.Jobs[job].Steps {
			if s.Run != "" {
				all = append(all, strings.Fields(s.Run)[1])
			}
		}
		return all
	}
	for job, want := range map[string]string{
		"check": "check lease-test",
		"stand": "build-cache env image up health migrate migrate-check access e2e diag down",
	} {
		if got := strings.Join(run(job), " "); got != want {
			t.Errorf("%s runs %q, want %q", job, got, want)
		}
	}
	// What a failed run leaves behind: the journal with the secrets hidden and
	// the runs, and no other file.
	var kept []string
	for _, name := range slices.Sorted(maps.Keys(w.Jobs)) {
		for _, s := range w.Jobs[name].Steps {
			if strings.HasPrefix(s.Uses, uploadArtifact+"@") {
				kept = append(kept, name+": "+strings.Join(strings.Fields(s.With["path"]), " "))
			}
		}
	}
	if got := strings.Join(kept, "; "); got != "stand: runs/ ${{ runner.temp }}/diag" {
		t.Errorf("the artifacts are %q", got)
	}
	// buf breaking needs the whole history.
	if w.Jobs["check"].Steps[0].With["fetch-depth"] != "0" {
		t.Error("check: the checkout is shallow")
	}
}

// The rules are tried on a workflow that breaks them one at a time.
func TestRulesOfWorkflows(t *testing.T) {
	data, err := os.ReadFile("../../.github/workflows/ci.yml")
	if err != nil {
		t.Fatal(err)
	}
	good := string(data)
	const checkout = "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1"
	for name, change := range map[string]struct{ old, new, want string }{
		"always kept": {
			"- run: make env\n", "- uses: actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9 # v7.0.2\n      - run: make env\n",
			"only after a failure",
		},
		"tag":          {checkout, "actions/checkout@v7", "not pinned"},
		"short hash":   {checkout, "actions/checkout@3d3c42e5aac5 # v7.0.1", "not pinned"},
		"no version":   {checkout, "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1", "not pinned"},
		"write":        {"contents: read", "contents: write", "permissions"},
		"more rights":  {"contents: read", "contents: read\n  packages: write", "permissions"},
		"job rights":   {"    timeout-minutes: 45\n", "    timeout-minutes: 45\n    permissions: write-all\n", "no permissions of its own"},
		"ignored":      {"- run: make check\n", "- run: make check\n        continue-on-error: true\n", "continue-on-error"},
		"secret":       {"- run: make check\n", "- run: make check\n        name: ${{ secrets.X }}\n", "secrets"},
		"latest":       {"ubuntu-24.04", "ubuntu-latest", "not a version"},
		"no timeout":   {"    timeout-minutes: 45\n", "", "timeout-minutes"},
		"command":      {"- run: make check\n", "- run: go test ./...\n", "Makefile"},
		"until green":  {"- run: make check\n", "- run: make check || make check\n", "Makefile"},
		"cancel":       {"jobs:\n", "concurrency: ci\njobs:\n", "concurrency"},
		"one branch":   {`["**"]`, `[main]`, "every branch"},
		"token kept":   {"persist-credentials: false", "persist-credentials: true", "keeps the token"},
		"skipped":      {"- run: make check\n", "- run: make check\n        if: false\n", "may not have if"},
		"only green":   {"- run: make lease-test\n", "- run: make lease-test\n        if: success()\n", "may not have if"},
		"skipped job":  {"    timeout-minutes: 45\n", "    timeout-minutes: 45\n    if: false\n", "field if not found"},
		"other if":     {"if: always()", "if: success()", "may not have if"},
		"if moved":     {"- run: make env\n", "- run: make env\n        if: failure()\n", "may not have if"},
		"shell":        {"- run: make check\n", "- run: make check\n        shell: true {0}\n", "field shell not found"},
		"shell of all": {"jobs:\n", "defaults:\n  run:\n    shell: true {0}\njobs:\n", "field defaults not found"},
		"unknown key":  {"    timeout-minutes: 45\n", "    timeout-minutes: 45\n    strategy: {}\n", "field strategy not found"},
	} {
		if !strings.Contains(good, change.old) {
			t.Fatalf("%s: no %q in the workflow", name, change.old)
		}
		found := strings.Join(problems([]byte(strings.Replace(good, change.old, change.new, 1))), "\n")
		if !strings.Contains(found, change.want) {
			t.Errorf("%s: want %q, got %q", name, change.want, found)
		}
	}
}
