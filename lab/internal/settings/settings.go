// Package settings is the strict reader of configs/ of the laboratory. It does
// not share code with the services (TZ 7). Every error names the file and the
// key.
package settings

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	"dsp-lab/lab/internal/yamlstrict"
)

const (
	trafficFile   = "traffic.yaml"
	scenariosFile = "scenarios.yaml"
	exchangesFile = "exchanges.yaml"
	defaultFile   = "default.yaml"
)

// Files are the parsed settings, before a scenario is chosen.
type Files struct {
	traffic, scenarios, defaults *yaml.Node // defaults has the profile merged in
	exchanges                    []Exchange
	environ                      []string
	profile                      string
}

// Run is what one run or one seed works with.
type Run struct {
	Scenario  *Scenario // nil for the empty name
	Traffic   Traffic
	Exchanges []Exchange
	Keys      Keys
	// Services are the keys of default.yaml that the scenario and --set replace,
	// as "section.key" and the text of the value: lab run hands them to the
	// services as variables, see EnvName.
	Services map[string]string
}

// EnvName is the variable that replaces the key "section.key" (TZ 5).
func EnvName(key string) string {
	return "DSP_" + strings.ToUpper(strings.ReplaceAll(key, ".", "_"))
}

// Load reads the files of dir. profile is DSP_PROFILE and may be empty. Every
// scenario is checked, not only the one that will run.
func Load(dir, profile string, environ []string) (*Files, error) {
	f := &Files{environ: environ, profile: profile}
	root := os.DirFS(dir)
	var err error
	if f.traffic, err = read(root, trafficFile); err != nil {
		return nil, err
	}
	if f.scenarios, err = read(root, scenariosFile); err != nil {
		return nil, err
	}
	exchanges, err := read(root, exchangesFile)
	if err != nil {
		return nil, err
	}
	if f.defaults, err = read(root, defaultFile); err != nil {
		return nil, err
	}
	if profile != "" {
		if profile != filepath.Base(profile) || profile == "default" {
			return nil, fmt.Errorf("unknown profile %q", profile)
		}
		over, err := read(root, profile+".yaml")
		if err != nil {
			return nil, err
		}
		merge(f.defaults, over)
	}
	var list struct {
		Exchanges []Exchange `yaml:"exchanges"`
	}
	if err := yamlstrict.Decode(exchanges, "", &list); err != nil {
		return nil, fmt.Errorf("%s: %w", exchangesFile, err)
	}
	if err := checkExchanges(list.Exchanges); err != nil {
		return nil, fmt.Errorf("%s: %w", exchangesFile, err)
	}
	f.exchanges = list.Exchanges
	if err := checkSeedVariables(environ); err != nil {
		return nil, err
	}

	if _, err := f.Resolve("", nil); err != nil {
		return nil, err
	}
	for _, name := range f.Scenarios() {
		if _, err := f.Resolve(name, nil); err != nil {
			return nil, err
		}
	}
	return f, nil
}

// Scenarios lists the names of scenarios.yaml in its order.
func (f *Files) Scenarios() []string {
	var names []string
	for i := 0; i+1 < len(f.scenarios.Content); i += 2 {
		names = append(names, f.scenarios.Content[i].Value)
	}
	return names
}

// Resolve applies to the files the scenario and then sets, each "key=value":
//
//	a key of the scenario     load.rps=2000, limits.p99_ms_max=20
//	a key of traffic.yaml     market.base_ctr=0.02
//	a key of default.yaml     bidder.debug_delay_ms=200
//	a size of the profile     seed.campaigns=1000
//
// The empty name means no scenario. A key that would change nothing is refused:
// of a section no service reads in a run, and seed.profiles before stage 5.
// Keys of a service that lab does not read are not checked here: the service
// rejects an unknown one at start.
func (f *Files) Resolve(name string, sets []string) (*Run, error) {
	var scenario *yaml.Node
	if name != "" {
		n := yamlstrict.Get(f.scenarios, name)
		if n == nil {
			return nil, fmt.Errorf("%s: no scenario %q: there are %s", scenariosFile, name, strings.Join(f.Scenarios(), ", "))
		}
		scenario = yamlstrict.Clone(n)
		if scenario.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("%s: %s: want a section of keys", scenariosFile, name)
		}
	}
	var marketSets, serviceSets []override
	seedSets := map[string]string{}
	for _, set := range sets {
		o, err := parseSet(set)
		if err != nil {
			return nil, err
		}
		switch head := o.path[0]; {
		case head == "market" && len(o.path) > 1:
			o.path = o.path[1:]
			marketSets = append(marketSets, o)
		case slices.Contains(scenarioKeys, head):
			if scenario == nil {
				return nil, fmt.Errorf("--set %s: there is no scenario", o.key())
			}
			if err := yamlstrict.Set(scenario, o.path, o.value); err != nil {
				return nil, fmt.Errorf("--set %s: %w", o.key(), err)
			}
		case head == "seed":
			text, err := f.seedSetting(o.key(), o.value)
			if err != nil {
				return nil, fmt.Errorf("--set %w", err)
			}
			seedSets[o.key()] = text
		case f.isSetting(o.key()):
			serviceSets = append(serviceSets, o)
		default:
			return nil, fmt.Errorf("--set %s: unknown key", o.key())
		}
	}

	run := &Run{Exchanges: slices.Clone(f.exchanges), Services: map[string]string{}}
	traffic := yamlstrict.Clone(f.traffic)
	scenarioSeed := map[string]string{}
	if scenario != nil {
		if err := run.scenario(f, name, scenario, traffic, scenarioSeed); err != nil {
			return nil, fmt.Errorf("%s: %w", scenariosFile, err)
		}
	}
	maps.Copy(scenarioSeed, seedSets) // --set is after the scenario
	for _, o := range marketSets {
		if err := yamlstrict.Set(traffic, o.path, o.value); err != nil {
			return nil, fmt.Errorf("--set market.%s: %w", o.key(), err)
		}
	}
	for _, o := range serviceSets {
		text, err := textOf(o.value)
		if err != nil {
			return nil, fmt.Errorf("--set %s: %w", o.key(), err)
		}
		run.Services[o.key()] = text
	}

	where := trafficFile
	if name != "" {
		where += " of scenario " + name
	}
	if err := yamlstrict.Decode(traffic, "", &run.Traffic); err != nil {
		return nil, fmt.Errorf("%s: %w", where, err)
	}
	if err := checkTraffic(&run.Traffic); err != nil {
		return nil, fmt.Errorf("%s: %w", where, err)
	}
	keys, err := f.keys(run.Services, scenarioSeed)
	if err != nil {
		return nil, err
	}
	run.Keys = keys
	return run, nil
}

// scenario decodes the node of a scenario into the run and applies its market
// and settings.
func (run *Run) scenario(f *Files, name string, node, traffic *yaml.Node, seed map[string]string) error {
	s := &Scenario{TimeScale: 1}
	if err := yamlstrict.Decode(node, name, s); err != nil {
		return err
	}
	if err := checkScenario(name, s); err != nil {
		return err
	}
	run.Scenario = s
	if s.Market.Kind != 0 {
		if s.Market.Kind != yaml.MappingNode {
			return fmt.Errorf("%s.market: want a section of keys", name)
		}
		// A key of market replaces the whole value of traffic.yaml.
		for i := 0; i+1 < len(s.Market.Content); i += 2 {
			key := s.Market.Content[i].Value
			if yamlstrict.Get(traffic, key) == nil {
				return fmt.Errorf("%s.market.%s: unknown key", name, key)
			}
			if err := yamlstrict.Set(traffic, []string{key}, s.Market.Content[i+1]); err != nil {
				return fmt.Errorf("%s.market: %w", name, err)
			}
		}
	}
	for _, key := range slices.Sorted(maps.Keys(s.Settings)) {
		value := s.Settings[key]
		if strings.HasPrefix(key, "seed.") {
			text, err := f.seedSetting(key, &value)
			if err != nil {
				return fmt.Errorf("%s.settings.%w", name, err)
			}
			seed[key] = text
			continue
		}
		if !f.isSetting(key) {
			return fmt.Errorf("%s.settings.%s: unknown key", name, key)
		}
		text, err := textOf(&value)
		if err != nil {
			return fmt.Errorf("%s.settings.%s: %w", name, key, err)
		}
		run.Services[key] = text
	}
	return nil
}

// keys reads what lab needs of default.yaml. The order of TZ 5: the file, the
// profile, the variables; then what the scenario and --set replace.
func (f *Files) keys(services, seed map[string]string) (Keys, error) {
	var k Keys
	read := func(key string, out any) error {
		section, name, _ := strings.Cut(key, ".")
		node := yamlstrict.Get(yamlstrict.Get(f.defaults, section), name)
		source := defaultFile
		if text, ok := f.lookup(EnvName(key)); ok {
			node, source = scalar(text), EnvName(key)
		}
		if text, ok := services[key]; ok {
			node, source = scalar(text), "settings"
		}
		if node == nil {
			return fmt.Errorf("%s: %s: missing key", source, key)
		}
		if err := yamlstrict.Decode(node, key, out); err != nil {
			return fmt.Errorf("%s: %w", source, err)
		}
		return nil
	}
	for _, item := range []struct {
		key string
		out any
	}{
		{"bidder.tmax_default_ms", &k.TmaxDefaultMs},
		{"bidder.global_max_bid_micros", &k.GlobalMaxBidMicros},
		{"budget.bid_exp_s", &k.BidExpS},
		{"budget.open_window_s", &k.OpenWindowS},
	} {
		if err := read(item.key, item.out); err != nil {
			return Keys{}, err
		}
	}
	for key, v := range map[string]int64{
		"bidder.tmax_default_ms": int64(k.TmaxDefaultMs), "bidder.global_max_bid_micros": k.GlobalMaxBidMicros,
		"budget.bid_exp_s": int64(k.BidExpS), "budget.open_window_s": int64(k.OpenWindowS),
	} {
		if v <= 0 {
			return Keys{}, fmt.Errorf("%s: want a number above zero", key)
		}
	}

	node := yamlstrict.Get(f.defaults, "seed")
	if node == nil {
		if f.profile != "" {
			return Keys{}, fmt.Errorf("%s.yaml: seed: missing key", f.profile)
		}
		return k, nil
	}
	node = yamlstrict.Clone(node)
	for _, name := range seedNames {
		text, ok := f.lookup(EnvName("seed." + name))
		if set, replaced := seed["seed."+name]; replaced {
			text, ok = set, true
		}
		if ok {
			if err := yamlstrict.Set(node, []string{name}, scalar(text)); err != nil {
				return Keys{}, fmt.Errorf("seed.%s: %w", name, err)
			}
		}
	}
	k.Seed = &Seed{}
	if err := yamlstrict.Decode(node, "seed", k.Seed); err != nil {
		return Keys{}, fmt.Errorf("%s.yaml: %w", f.profile, err)
	}
	for _, c := range []struct {
		name string
		ok   bool
	}{
		{"advertisers", k.Seed.Advertisers > 0},
		{"campaigns", k.Seed.Campaigns > 0},
		{"profiles", k.Seed.Profiles >= 0},
	} {
		if !c.ok {
			return Keys{}, fmt.Errorf("%s.yaml: seed.%s: want a number above zero", f.profile, c.name)
		}
	}
	return k, nil
}

func (f *Files) lookup(name string) (string, bool) {
	value, found := "", false
	for _, entry := range f.environ {
		if n, v, _ := strings.Cut(entry, "="); n == name {
			value, found = v, true
		}
	}
	return value, found
}

// isSetting reports whether key is "section.name" of a section of default.yaml
// that a service reads.
func (f *Files) isSetting(key string) bool {
	section, name, ok := strings.Cut(key, ".")
	return ok && name != "" && slices.Contains(serviceSections, section) && yamlstrict.Get(f.defaults, section) != nil
}

// Knows reports whether key is "section.name" of default.yaml with the profile,
// for a section that a service reads in a run.
func (f *Files) Knows(key string) bool {
	section, name, _ := strings.Cut(key, ".")
	return f.isSetting(key) && yamlstrict.Get(yamlstrict.Get(f.defaults, section), name) != nil
}

// seedNames are the keys of the section seed of a profile.
var seedNames = []string{"advertisers", "campaigns", "profiles"}

// seedSetting checks a replacement of a key of seed and returns its text. The
// error starts with the key.
func (f *Files) seedSetting(key string, value *yaml.Node) (string, error) {
	switch {
	case key == "seed.profiles":
		return "", fmt.Errorf("%s: profiles are not created before stage 5", key)
	case key != "seed.advertisers" && key != "seed.campaigns":
		return "", fmt.Errorf("%s: unknown key", key)
	case yamlstrict.Get(f.defaults, "seed") == nil:
		return "", fmt.Errorf("%s: sizes of a seed need a profile", key)
	}
	text, err := textOf(value)
	if err != nil {
		return "", fmt.Errorf("%s: %w", key, err)
	}
	return text, nil
}

// checkSeedVariables rejects a misspelled DSP_SEED_ variable: it would change
// nothing and say nothing. The error never quotes a value.
func checkSeedVariables(environ []string) error {
	for _, entry := range environ {
		name, _, _ := strings.Cut(entry, "=")
		known := slices.ContainsFunc(seedNames, func(n string) bool { return name == EnvName("seed."+n) })
		if strings.HasPrefix(name, EnvName("seed.")) && !known {
			return fmt.Errorf("%s: unknown variable", name)
		}
	}
	return nil
}

type override struct {
	path  []string
	value *yaml.Node
}

func (o override) key() string { return strings.Join(o.path, ".") }

func parseSet(set string) (override, error) {
	key, text, ok := strings.Cut(set, "=")
	path := strings.Split(key, ".")
	if !ok || text == "" || slices.Contains(path, "") {
		return override{}, fmt.Errorf("--set %q: want key=value", set)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(text), &doc); err != nil || len(doc.Content) != 1 {
		return override{}, fmt.Errorf("--set %s: the value is not YAML", key)
	}
	return override{path: path, value: yamlstrict.Clone(doc.Content[0])}, nil
}

// scalar makes a node of a text, so that its type is told by YAML rules.
func scalar(text string) *yaml.Node {
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(text), &doc); err != nil || len(doc.Content) != 1 {
		return &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: text}
	}
	return doc.Content[0]
}

// textOf writes a value the way a variable holds it.
func textOf(n *yaml.Node) (string, error) {
	const want = "want a value or a list of values"
	switch n.Kind {
	case yaml.ScalarNode:
		return n.Value, nil
	case yaml.SequenceNode:
		parts := make([]string, len(n.Content))
		for i, child := range n.Content {
			if child.Kind != yaml.ScalarNode {
				return "", errors.New(want)
			}
			parts[i] = child.Value
			if child.Tag == "!!str" {
				parts[i] = strconv.Quote(child.Value)
			}
		}
		return "[" + strings.Join(parts, ", ") + "]", nil
	default:
		return "", errors.New(want)
	}
}

// merge puts the keys of over into base, section by section.
func merge(base, over *yaml.Node) {
	for i := 0; i+1 < len(over.Content); i += 2 {
		key, value := over.Content[i], over.Content[i+1]
		old := yamlstrict.Get(base, key.Value)
		switch {
		case old == nil:
			base.Content = append(base.Content, key, value)
		case old.Kind == yaml.MappingNode && value.Kind == yaml.MappingNode:
			merge(old, value)
		default:
			*old = *value
		}
	}
}

func read(root fs.FS, name string) (*yaml.Node, error) {
	data, err := fs.ReadFile(root, name)
	if err != nil {
		return nil, fmt.Errorf("read settings: %w", err)
	}
	n, err := yamlstrict.Parse(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return n, nil
}
