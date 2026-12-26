// Package compose_test checks the Compose files against TZ 3.2, 3.3 and 9.1 and
// against the memory table of docs/tasks/stage-0.md. It needs no Docker, apart
// from TestAlertThresholds, which -short leaves out.
package compose_test

import (
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"

	"dsp-lab/platform/token"
)

type service struct {
	Image       string            `yaml:"image"`
	Entrypoint  []string          `yaml:"entrypoint"`
	Profiles    []string          `yaml:"profiles"`
	Cpuset      string            `yaml:"cpuset"`
	Cpus        string            `yaml:"cpus"`
	MemLimit    string            `yaml:"mem_limit"`
	Environment map[string]string `yaml:"environment"`
	Networks    yaml.Node         `yaml:"networks"`
	Volumes     []string          `yaml:"volumes"`
	Ports       []string          `yaml:"ports"`
	Command     []string          `yaml:"command"`
	NetworkMode string            `yaml:"network_mode"`
	PullPolicy  string            `yaml:"pull_policy"`
	Build       *struct{}         `yaml:"build"`
	Sysctls     map[string]string `yaml:"sysctls"`
	Restart     string            `yaml:"restart"`
	Healthcheck *struct {
		Interval string `yaml:"interval"`
	} `yaml:"healthcheck"`
}

func services(t *testing.T) map[string]service {
	t.Helper()
	data, err := os.ReadFile("compose.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var file struct {
		Name     string             `yaml:"name"`
		Services map[string]service `yaml:"services"`
	}
	if err := yaml.Unmarshal(data, &file); err != nil {
		t.Fatal(err)
	}
	if file.Name != "dsp-lab" {
		t.Errorf("project name %q", file.Name)
	}
	return file.Services
}

// networks returns the networks of a service in the order of the file, and the
// one with the highest priority. Several networks without different priorities
// are reported: Compose 2.19 then leaves one of them unattached at random.
func (s service) networks(t *testing.T) (names []string, first string) {
	t.Helper()
	if s.Networks.Kind == yaml.SequenceNode {
		if err := s.Networks.Decode(&names); err != nil {
			t.Fatal(err)
		}
		if len(names) > 1 {
			t.Errorf("networks %v have no priorities", names)
		}
		return names, strings.Join(names, " ")
	}
	best, seen := 0, map[int]bool{}
	for i := 0; i+1 < len(s.Networks.Content); i += 2 {
		var options struct {
			Priority int `yaml:"priority"`
		}
		if err := s.Networks.Content[i+1].Decode(&options); err != nil {
			t.Fatal(err)
		}
		name := s.Networks.Content[i].Value
		names = append(names, name)
		if options.Priority <= 0 || seen[options.Priority] {
			t.Errorf("networks %v: the priority of %s is missing or repeated", names, name)
		}
		seen[options.Priority] = true
		if options.Priority > best {
			best, first = options.Priority, name
		}
	}
	return names, first
}

func envFile(t *testing.T, path string) map[string]string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	vars := map[string]string{}
	for line := range strings.Lines(string(data)) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, value, ok := strings.Cut(line, "=")
		if _, twice := vars[name]; !ok || twice {
			t.Fatalf("%s: bad or repeated line %q", path, line)
		}
		vars[name] = value
	}
	return vars
}

var reference = regexp.MustCompile(`\$\{([A-Z0-9_]+)`)

func referenced(value string) string {
	if m := reference.FindStringSubmatch(value); m != nil {
		return m[1]
	}
	return ""
}

func megabytes(t *testing.T, value string) int {
	t.Helper()
	number := strings.TrimSuffix(strings.TrimSuffix(value, "MiB"), "m")
	n, err := strconv.Atoi(number)
	if err != nil {
		t.Fatalf("size %q: want m or MiB", value)
	}
	return n
}

func TestMemorySets(t *testing.T) {
	all := services(t)
	groups := []struct {
		members []string
		small   int
		big     int
	}{
		// 1 GB on both sets: decision 011, 1.
		{[]string{"bidder"}, 1024, 1024},
		{[]string{"lab"}, 1024, 1024},
		{[]string{"tracker", "budgeter", "profiler", "analytics", "control", "billing", "trainer"}, 768, 1536},
		{[]string{"aerospike"}, 768, 1536},
		{[]string{"redis", "postgres"}, 384, 512},
		{[]string{"kafka"}, 896, 1536},
		{[]string{"clickhouse"}, 1280, 2560},
		{[]string{"prometheus", "grafana", "pyroscope"}, 768, 1536},
	}
	var grouped []string
	for _, g := range groups {
		grouped = append(grouped, g.members...)
	}
	var running []string
	for name, s := range all {
		if referenced(s.MemLimit) == "" {
			t.Errorf("%s: no memory limit from the set", name)
		}
		if !slices.Contains(s.Profiles, "tools") && !slices.Contains(s.Profiles, "lease") {
			running = append(running, name)
		}
	}
	slices.Sort(running)
	slices.Sort(grouped)
	if !slices.Equal(running, grouped) {
		t.Fatalf("running containers %v, table %v", running, grouped)
	}

	for set, total := range map[string]int{"limits-8gb.env": 6912, "limits-12gb.env": 11264} {
		vars := envFile(t, set)
		limit := func(name string) int { return megabytes(t, vars[referenced(all[name].MemLimit)]) }
		sum := 0
		for _, g := range groups {
			got, want := 0, g.small
			if set == "limits-12gb.env" {
				want = g.big
			}
			for _, name := range g.members {
				got += limit(name)
			}
			if got != want {
				t.Errorf("%s: %v have %d MB, want %d", set, g.members, got, want)
			}
			sum += got
		}
		if sum != total {
			t.Errorf("%s: total %d MB, want %d", set, sum, total)
		}
		for name, s := range all {
			if m, ok := s.Environment["GOMEMLIMIT"]; ok {
				inner := megabytes(t, vars[referenced(m)])
				if inner <= 0 || inner*10 > limit(name)*9 {
					t.Errorf("%s: %s: GOMEMLIMIT %d MiB does not fit under %d MB", set, name, inner, limit(name))
				}
			} else if strings.HasPrefix(s.Image, "dsp-") && !slices.Contains(s.Profiles, "tools") {
				t.Errorf("%s: no GOMEMLIMIT", name)
			}
		}
		heap := regexp.MustCompile(`-Xmx(\d+)m`).FindStringSubmatch(vars["KAFKA_HEAP_OPTS"])
		if heap == nil || megabytes(t, heap[1]+"m")*2 > limit("kafka") {
			t.Errorf("%s: the heap of Kafka %q takes more than half of its limit", set, vars["KAFKA_HEAP_OPTS"])
		}
		if n, err := strconv.Atoi(vars["CLICKHOUSE_MAX_MEMORY"]); err != nil || n>>20 >= limit("clickhouse")*9/10 {
			t.Errorf("%s: CLICKHOUSE_MAX_MEMORY %q", set, vars["CLICKHOUSE_MAX_MEMORY"])
		}
		if n := megabytes(t, strings.TrimSuffix(vars["REDIS_MAXMEMORY"], "b")); n*3 > limit("redis")*2 {
			t.Errorf("%s: Redis maxmemory %d leaves no room to rewrite its file", set, n)
		}
	}
	// Both sets define the same names.
	a, b := slices.Sorted(maps.Keys(envFile(t, "limits-8gb.env"))), slices.Sorted(maps.Keys(envFile(t, "limits-12gb.env")))
	if !slices.Equal(a, b) {
		t.Errorf("the sets define different names: %v and %v", a, b)
	}
}

// TZ 3.2 and 3.3: a container sees only the storage it may use, and gets only
// its own secrets.
func TestAccess(t *testing.T) {
	want := map[string]struct{ networks, secrets string }{
		"bidder":      {"app kafka aerospike pyroscope", "DSP_TOKEN_KEYS"},
		"tracker":     {"app kafka", "DSP_TOKEN_KEYS"},
		"budgeter":    {"app kafka redis", ""},
		"profiler":    {"app kafka aerospike", ""},
		"analytics":   {"app kafka clickhouse", "CLICKHOUSE_ANALYTICS_PASSWORD"},
		"control":     {"app kafka postgres", "CONTROL_ADMIN_KEY POSTGRES_CONTROL_PASSWORD"},
		"billing":     {"app kafka postgres", "POSTGRES_BILLING_PASSWORD"},
		"trainer":     {"app", ""},
		"lab":         {"app postgres clickhouse redis aerospike pyroscope", "CLICKHOUSE_LAB_PASSWORD"},
		"kafkactl":    {"kafka", ""},
		"kafka":       {"kafka", ""},
		"postgres":    {"postgres", "POSTGRES_ADMIN_PASSWORD POSTGRES_BILLING_PASSWORD POSTGRES_CONTROL_PASSWORD POSTGRES_LAB_PASSWORD"},
		"clickhouse":  {"clickhouse", "CLICKHOUSE_ANALYTICS_PASSWORD CLICKHOUSE_LAB_PASSWORD"},
		"redis":       {"redis", "REDIS_BUDGETER_PASSWORD REDIS_LAB_PASSWORD"},
		"aerospike":   {"aerospike", ""},
		"prometheus":  {"app obs", ""},
		"grafana":     {"obs", "GRAFANA_ADMIN_PASSWORD"},
		"pyroscope":   {"obs pyroscope", ""},
		"redis-lease": {"lease", ""},
	}
	all := services(t)
	if len(all) != len(want) {
		t.Errorf("%d services, want %d", len(all), len(want))
	}
	secret := regexp.MustCompile(`PASSWORD|TOKEN_KEYS|ADMIN_KEY`)
	for name, s := range all {
		var secrets []string
		for _, value := range s.Environment {
			if v := referenced(value); secret.MatchString(v) {
				secrets = append(secrets, v)
			}
		}
		slices.Sort(secrets)
		if got := strings.Join(secrets, " "); got != want[name].secrets {
			t.Errorf("%s gets %q, want %q", name, got, want[name].secrets)
		}
		names, first := s.networks(t)
		if got := strings.Join(names, " "); got != want[name].networks {
			t.Errorf("%s is in %q, want %q", name, got, want[name].networks)
		}
		// Its database is there when "migrate" starts.
		databases := map[string]string{"analytics": "clickhouse", "control": "postgres", "billing": "postgres", "lab": "clickhouse"}
		if databases[name] != "" && first != databases[name] {
			t.Errorf("%s: the network of the highest priority is %q, want %q", name, first, databases[name])
		}
		// From the computer: Grafana, and the addresses that lab on the computer
		// uses. All on 127.0.0.1 (the gRPC of control has no keys), and not the
		// port of the exchanges.
		ports := map[string][]string{
			"grafana": {"127.0.0.1:${GRAFANA_PORT:-13000}:3000"},
			"bidder":  {"127.0.0.1:${BIDDER_ADMIN_PORT:-19091}:9090"},
			"lab":     {"127.0.0.1:${LAB_PORT:-19090}:9090"},
			"control": {
				"127.0.0.1:${CONTROL_API_PORT:-18080}:8080", "127.0.0.1:${CONTROL_GRPC_PORT:-18081}:8081",
				"127.0.0.1:${CONTROL_ADMIN_PORT:-19092}:9090",
			},
		}
		if !slices.Equal(s.Ports, ports[name]) {
			t.Errorf("%s publishes %v, want %v", name, s.Ports, ports[name])
		}
	}
}

// The programs get what they need to work.
func TestStandOfPrograms(t *testing.T) {
	all := services(t)
	for name, want := range map[string]map[string]string{
		"bidder": {
			"DSP_BIDDER_EVENT_URL":  "http://tracker:8080",
			"DSP_FILES_DIR":         "/var/lib/dsp",
			"DSP_OBS_PYROSCOPE_URL": "${PYROSCOPE_URL-}",
		},
		"lab": {
			"DSP_PROFILE": "laptop", "DSP_LAB_BIDDER_URL": "http://bidder:8080",
			"DSP_OBS_PYROSCOPE_URL": "${PYROSCOPE_URL-}",
		},
		"control": {
			"DSP_PROFILE": "laptop", "DSP_FILES_DIR": "/var/lib/dsp",
			"DSP_CONTROL_ADMIN_KEY": "${CONTROL_ADMIN_KEY:?run make env}",
		},
	} {
		for variable, value := range want {
			if got := all[name].Environment[variable]; got != value {
				t.Errorf("%s: %s=%q, want %q", name, variable, got, value)
			}
		}
	}
	if !slices.Equal(all["lab"].Command, []string{"exchange"}) {
		t.Errorf("lab runs %v", all["lab"].Command)
	}
	// lab keeps ports to call from while the bidder hangs, and none of them is
	// one it listens on.
	sysctls := all["lab"].Sysctls
	low, high, _ := strings.Cut(sysctls["net.ipv4.ip_local_port_range"], " ")
	first, err1 := strconv.Atoi(low)
	last, err2 := strconv.Atoi(high)
	if sysctls["net.ipv4.tcp_tw_reuse"] != "1" || err1 != nil || err2 != nil || first <= 9090 || last != 65535 {
		t.Errorf("lab: sysctls %v", sysctls)
	}
	// The campaigns come through control: no container writes a snapshot for lab,
	// and none but control holds the key of its administrator.
	for name, s := range all {
		if name == "lab-seed" {
			t.Error("the container lab-seed is back")
		}
		for variable := range s.Environment {
			if variable == "DSP_LAB_FILES_DIR" || variable == "DSP_LAB_CONTROL_KEY" ||
				variable == "DSP_CONTROL_ADMIN_KEY" && name != "control" {
				t.Errorf("%s: %s", name, variable)
			}
		}
	}
}

// TZ 3.3: every folder has one writer, and the others read it only.
func TestFileFolders(t *testing.T) {
	want := map[string]string{
		"snapshots":        "control:rw bidder:ro tracker:ro lab:ro",
		"uploads-segments": "control:rw profiler:ro",
		"raw-events":       "analytics:rw billing:ro",
		"training":         "analytics:rw trainer:ro",
		"models":           "trainer:rw bidder:ro",
	}
	got := map[string][]string{}
	for name, s := range services(t) {
		for _, v := range s.Volumes {
			parts := strings.Split(v, ":")
			if _, ok := want[parts[0]]; !ok {
				continue
			}
			mode := "rw"
			if len(parts) == 3 {
				mode = parts[2]
			}
			got[parts[0]] = append(got[parts[0]], name+":"+mode)
			// The folder of the image gives a new volume its owner.
			path := "/var/lib/dsp/" + strings.Replace(parts[0], "-", "/", 1)
			if parts[1] != path {
				t.Errorf("%s mounts %s on %s, want %s", name, parts[0], parts[1], path)
			}
		}
	}
	dockerfile, err := os.ReadFile("../../Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	for volume, users := range want {
		a, b := strings.Fields(users), got[volume]
		slices.Sort(a)
		slices.Sort(b)
		if !slices.Equal(a, b) {
			t.Errorf("%s: %v, want %v", volume, b, a)
		}
		if !strings.Contains(string(dockerfile), "/out/data/"+strings.Replace(volume, "-", "/", 1)) {
			t.Errorf("the image has no folder for %s", volume)
		}
	}
}

func TestContainers(t *testing.T) {
	cpus := map[string]string{
		"bidder": "0-1", "lab": "2-3",
		"kafka": "6-7", "clickhouse": "6-7", "prometheus": "6-7", "grafana": "6-7", "pyroscope": "6-7",
	}
	pinned, free := envFile(t, "cpus-pinned.env"), envFile(t, "cpus-free.env")
	// With enough cores lab gets more of them, the rest stays as it was.
	wide := envFile(t, "cpus-wide.env")
	for name, value := range pinned {
		if name == "CPUSET_LAB" {
			value = "2-3,8-11"
		}
		if wide[name] != value {
			t.Errorf("cpus-wide.env: %s=%q, want %q", name, wide[name], value)
		}
	}
	if len(wide) != len(pinned) {
		t.Errorf("the files of cores define different names: %v and %v", wide, pinned)
	}
	// Both files define the same names, and the free one leaves all empty.
	if a, b := slices.Sorted(maps.Keys(pinned)), slices.Sorted(maps.Keys(free)); !slices.Equal(a, b) {
		t.Errorf("the files of cores define different names: %v and %v", a, b)
	}
	for name, value := range free {
		if value != "" {
			t.Errorf("cpus-free.env pins %s=%s", name, value)
		}
	}
	programs := []string{"bidder", "tracker", "budgeter", "profiler", "analytics", "control", "billing", "trainer", "lab"}
	for name, s := range services(t) {
		want := cpus[name]
		if want == "" {
			want = "4-5"
		}
		if got := pinned[referenced(s.Cpuset)]; got != want {
			t.Errorf("%s runs on %q (%s), want %q", name, got, s.Cpuset, want)
		}
		// A limit of processors larger than the machine is refused too.
		if s.Cpus != "" {
			t.Errorf("%s: cpus %q is not handled for a small machine", name, s.Cpus)
		}
		if slices.Contains(programs, name) || name == "kafkactl" {
			if !strings.HasPrefix(s.Image, "dsp-"+name+":${IMAGE_VERSION") {
				t.Errorf("%s: image %s", name, s.Image)
			}
		} else if !regexp.MustCompile(`:[^:@]+@sha256:[0-9a-f]{64}$`).MatchString(s.Image) || strings.Contains(s.Image, ":latest") {
			t.Errorf("%s: the image is not pinned: %s", name, s.Image)
		}
		oneOff := slices.Contains(s.Profiles, "tools") || slices.Contains(s.Profiles, "lease")
		if !oneOff && (s.Healthcheck == nil || s.Restart != "unless-stopped") {
			t.Errorf("%s: want a health check and restart unless-stopped", name)
		}
		obs := name == "prometheus" || name == "grafana" || name == "pyroscope"
		if slices.Contains(s.Profiles, "obs") != obs {
			t.Errorf("%s: profiles %v", name, s.Profiles)
		}
	}
	all := services(t)
	// A check runs on the cores of its container: rare on the measured ones.
	for _, name := range []string{"bidder", "lab"} {
		if h := all[name].Healthcheck; h == nil || h.Interval != "10s" {
			t.Errorf("%s: health check %+v, want an interval of 10s", name, h)
		}
	}
	if all["bidder"].Environment["GOMAXPROCS"] != "2" {
		t.Error("bidder: want GOMAXPROCS=2")
	}
	for _, name := range programs {
		if name != "lab" && all[name].Environment["DSP_PROFILE"] != "laptop" {
			t.Errorf("%s: no DSP_PROFILE", name)
		}
	}
}

func TestEnvFile(t *testing.T) {
	script, err := filepath.Abs("env.sh")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	create := func(name string) (string, map[string]string, string) {
		path := filepath.Join(dir, name)
		out, err := exec.Command("sh", script, path).CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", err, out)
		}
		return path, envFile(t, path), string(out)
	}
	path, vars, out := create("a.env")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode() != fs.FileMode(0o600) {
		t.Errorf("mode %v", info.Mode())
	}

	// Every secret of compose.yaml is there, random and never printed.
	data, err := os.ReadFile("compose.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range regexp.MustCompile(`\$\{([A-Z_]+):\?run make env\}`).FindAllStringSubmatch(string(data), -1) {
		if vars[m[1]] == "" {
			t.Errorf("%s is missing", m[1])
		}
	}
	_, other, _ := create("b.env")
	seen := map[string]bool{}
	for name, value := range vars {
		if strings.Contains(out, value) {
			t.Errorf("the value of %s is printed", name)
		}
		if seen[value] || value == other[name] || len(value) < 48 {
			t.Errorf("%s is not random enough", name)
		}
		seen[value] = true
	}
	keys, ok := strings.CutPrefix(vars["DSP_TOKEN_KEYS"], "1:")
	if _, err := token.ParseKeys(vars["DSP_TOKEN_KEYS"]); err != nil || !ok || len(keys) != 64 {
		t.Errorf("DSP_TOKEN_KEYS has a wrong format: %v", err)
	}

	// A complete file and a broken link stay as they are.
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link.env")
	if err := os.Symlink(filepath.Join(dir, "nowhere"), link); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{path, link} {
		out, err := exec.Command("sh", script, p).CombinedOutput()
		if err != nil || !strings.Contains(string(out), "left unchanged") {
			t.Errorf("%v: %s", err, out)
		}
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != string(before) {
		t.Errorf("the file was changed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "nowhere")); err == nil {
		t.Error("written through the link")
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 3 {
		t.Errorf("temporary files are left: %v, %v", entries, err)
	}
}

// A file of an earlier stage gets the names it does not have; its lines, in
// whatever form, stay byte for byte, and no value is printed. All values here
// are made up.
func TestEnvFileIsCompleted(t *testing.T) {
	const (
		admin  = "made-up-postgres-admin-value"
		quoted = "made-up-lab-value"
		tokens = "1:made-up-token-value"
	)
	for name, c := range map[string]struct {
		before string
		added  []string // among others
		kept   []string // names that must not be added again
	}{
		"of stage 1": {
			before: "# mine\nPOSTGRES_ADMIN_PASSWORD=" + admin + "\n  export REDIS_LAB_PASSWORD = \"" + quoted +
				"\"\nDSP_TOKEN_KEYS=" + tokens + "\nOTHER=1\n",
			added: []string{"CONTROL_ADMIN_KEY", "POSTGRES_CONTROL_PASSWORD"},
			kept:  []string{"POSTGRES_ADMIN_PASSWORD", "REDIS_LAB_PASSWORD", "DSP_TOKEN_KEYS"},
		},
		// The last line has no end: the first new name does not join it.
		"no newline at the end": {
			before: "POSTGRES_ADMIN_PASSWORD=" + admin,
			added:  []string{"CONTROL_ADMIN_KEY", "DSP_TOKEN_KEYS"},
			kept:   []string{"POSTGRES_ADMIN_PASSWORD"},
		},
		"empty": {before: "", added: []string{"CONTROL_ADMIN_KEY", "POSTGRES_ADMIN_PASSWORD"}},
		// A name in a comment or a longer name is not that name.
		"look-alikes": {
			before: "# CONTROL_ADMIN_KEY=old\nOLD_CONTROL_ADMIN_KEY=x\nCONTROL_ADMIN_KEY_2=y\n",
			added:  []string{"CONTROL_ADMIN_KEY"},
		},
	} {
		path := filepath.Join(t.TempDir(), "secrets")
		if err := os.WriteFile(path, []byte(c.before), 0o600); err != nil {
			t.Fatal(err)
		}
		run := func() string {
			out, err := exec.Command("sh", "env.sh", path).CombinedOutput()
			if err != nil {
				t.Fatalf("%s: %v: %s", name, err, out)
			}
			return string(out)
		}
		out := run()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		after := string(data)
		tail, ok := strings.CutPrefix(after, c.before)
		if !ok || !strings.HasSuffix(after, "\n") {
			t.Fatalf("%s: the earlier lines were changed:\n%q", name, after)
		}
		added := map[string]string{}
		for line := range strings.Lines(strings.TrimPrefix(tail, "\n")) {
			key, value, ok := strings.Cut(strings.TrimSuffix(line, "\n"), "=")
			if _, twice := added[key]; !ok || twice || len(value) < 48 {
				t.Fatalf("%s: added line %q", name, line)
			}
			added[key] = value
			if strings.Contains(out, value) {
				t.Errorf("%s: a new value of %s is printed", name, key)
			}
		}
		for _, key := range c.added {
			if added[key] == "" || !strings.Contains(out, key) {
				t.Errorf("%s: %s is not added or not told: %s", name, key, out)
			}
		}
		for _, key := range c.kept {
			if _, again := added[key]; again {
				t.Errorf("%s: %s is added again", name, key)
			}
		}
		for _, value := range []string{admin, quoted, "made-up-token"} {
			if strings.Contains(out, value) {
				t.Errorf("%s: an earlier value is printed: %s", name, out)
			}
		}
		if second := run(); !strings.Contains(second, "left unchanged") {
			t.Errorf("%s: the second run: %s", name, second)
		}
		if again, err := os.ReadFile(path); err != nil || string(again) != after {
			t.Errorf("%s: the second run changed the file: %v", name, err)
		}
	}
	// Not a file: an error.
	if out, err := exec.Command("sh", "env.sh", t.TempDir()).CombinedOutput(); err == nil {
		t.Errorf("a folder was taken: %s", out)
	}
}

// Every storage keeps its data on a named volume, in the folder its server
// writes to.
func TestDataVolumes(t *testing.T) {
	all := services(t)
	for name, want := range map[string]string{
		"kafka":      "kafka-data:/var/lib/kafka/data",
		"postgres":   "postgres-data:/var/lib/postgresql/data",
		"clickhouse": "clickhouse-data:/var/lib/clickhouse",
		"redis":      "redis-data:/data",
		"aerospike":  "aerospike-data:/opt/aerospike/data",
		"prometheus": "prometheus-data:/prometheus",
		"grafana":    "grafana-data:/var/lib/grafana",
		"pyroscope":  "pyroscope-data:/data",
	} {
		if !slices.Contains(all[name].Volumes, want) {
			t.Errorf("%s: no volume %s in %v", name, want, all[name].Volumes)
		}
	}
	if got := all["kafka"].Environment["KAFKA_LOG_DIRS"]; got != "/var/lib/kafka/data" {
		t.Errorf("Kafka writes to %q", got)
	}
}

// Redis holds money (TZ 6.3): nothing is evicted and writes go to a file.
func TestRedisKeepsMoney(t *testing.T) {
	redis := services(t)["redis"]
	if !slices.Equal(redis.Entrypoint, []string{"sh", "/start.sh"}) || !slices.Contains(redis.Volumes, "./redis/start.sh:/start.sh:ro") {
		t.Errorf("Redis does not start with redis/start.sh: %v, %v", redis.Entrypoint, redis.Volumes)
	}
	script, err := os.ReadFile("redis/start.sh")
	if err != nil {
		t.Fatal(err)
	}
	// The arguments of the server, on the joined lines of its command.
	_, command, ok := strings.Cut(strings.ReplaceAll(string(script), "\\\n", " "), "\nexec docker-entrypoint.sh redis-server ")
	if !ok {
		t.Fatal("the script does not end in the server")
	}
	command = strings.Join(strings.Fields(command), " ") + " "
	for _, want := range []string{
		"--maxmemory-policy noeviction ", "--appendonly yes ", "--appendfsync everysec ",
		// The file that check-storage.sh compares with the expected users.
		"--aclfile /data/users.acl ",
	} {
		if strings.Count(command, want) != 1 || strings.Count(command, strings.Fields(want)[0]+" ") != 1 {
			t.Errorf("want %q once in %q", want, command)
		}
	}
}

// "docker compose run" does not rebuild, and the tag of a changed tree stays
// the same: without a build "make migrate" would apply the files of an old image.
func TestMigrateBuildsFirst(t *testing.T) {
	// Read here only for the test cache, which does not see what make reads.
	if _, err := os.ReadFile("../../Makefile"); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("make", "-n", "-C", "../..", "migrate").CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	before, _, ok := strings.Cut(string(out), " run ")
	if !ok {
		t.Fatalf("no run: %s", out)
	}
	built := regexp.MustCompile(`for s in (.*); do .* build \$s`).FindStringSubmatch(before)
	if built == nil {
		t.Fatalf("nothing is built before the first run:\n%s", out)
	}
	for _, name := range []string{"kafkactl", "control", "billing", "analytics", "lab"} {
		if !slices.Contains(strings.Fields(built[1]), name) {
			t.Errorf("%s is not built", name)
		}
	}
}
