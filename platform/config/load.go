package config

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Variables that choose which files to read. They are not settings.
const (
	envDir     = "DSP_CONFIG_DIR" // directory with default.yaml and profiles
	envProfile = "DSP_PROFILE"    // profile name, for example "laptop"; empty means none

	envPrefix   = "DSP_"
	defaultDir  = "configs"
	defaultFile = "default.yaml"
)

var profileName = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*$`)

// Load reads the settings described by environ, a list of "NAME=value" pairs as
// returned by os.Environ.
//
// Error texts name files, keys and variables but never contain values: a value
// may be a secret that was put in the wrong place.
func Load(environ []string) (*Config, error) {
	vars := map[string]string{}
	for _, kv := range environ {
		name, value, ok := strings.Cut(kv, "=")
		if ok && strings.HasPrefix(name, envPrefix) {
			vars[name] = value
		}
	}

	dir := vars[envDir]
	if dir == "" {
		dir = defaultDir
	}
	files := []string{filepath.Join(dir, defaultFile)}
	if p := vars[envProfile]; p != "" {
		if !profileName.MatchString(p) {
			return nil, fmt.Errorf("%s: invalid profile name", envProfile)
		}
		files = append(files, filepath.Join(dir, p+".yaml"))
	}
	delete(vars, envDir)
	delete(vars, envProfile)

	cfg := &Config{dir: dir}
	root := reflect.ValueOf(cfg).Elem()
	set := map[string]bool{} // variable names of the settings that got a value
	for _, file := range files {
		if err := applyFile(root, file, set); err != nil {
			return nil, fmt.Errorf("config file %s: %w", file, err)
		}
	}
	if err := applyEnv(cfg, vars, set); err != nil {
		return nil, err
	}
	if err := validate(cfg, set); err != nil {
		return nil, err
	}
	return cfg, nil
}

var yamlLine = regexp.MustCompile(`line \d+`)

// parse reads one YAML document. The text of a parser error may quote the
// input, so only the line number is kept.
func parse(data []byte) (*yaml.Node, error) {
	dec := yaml.NewDecoder(strings.NewReader(string(data)))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, syntaxError(err)
	}
	var next yaml.Node
	if err := dec.Decode(&next); !errors.Is(err, io.EOF) {
		return nil, errors.New("more than one YAML document")
	}
	return doc.Content[0], nil
}

func syntaxError(err error) error {
	if line := yamlLine.FindString(err.Error()); line != "" {
		return fmt.Errorf("invalid YAML at %s", line)
	}
	return errors.New("invalid YAML")
}

func applyFile(root reflect.Value, file string, set map[string]bool) error {
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	node, err := parse(data)
	if err != nil || node == nil {
		return err
	}
	return apply(root, node, "", set)
}

// apply merges node into dst: mappings merge key by key, everything else
// replaces the previous value. The settings that got a value are added to set.
func apply(dst reflect.Value, node *yaml.Node, path string, set map[string]bool) error {
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	if node.ShortTag() == "!!null" {
		return fmt.Errorf("key %q has no value", path)
	}
	if dst.Kind() != reflect.Struct {
		// Decode into a fresh value: a list replaces the old one entirely.
		out := reflect.New(dst.Type())
		if !typeMatches(dst.Type(), node) || node.Decode(out.Interface()) != nil {
			return fmt.Errorf("key %q: expected %s", path, dst.Type())
		}
		dst.Set(out.Elem())
		set[envName(path)] = true
		return nil
	}
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("key %q: expected a mapping", path)
	}
	fields := fieldsOf(dst.Type())
	seen := map[string]bool{}
	for i := 0; i+1 < len(node.Content); i += 2 {
		name := node.Content[i].Value
		full := name
		if path != "" {
			full = path + "." + name
		}
		index, ok := fields[name]
		if !ok {
			return fmt.Errorf("unknown key %q", full)
		}
		if seen[name] {
			return fmt.Errorf("duplicate key %q", full)
		}
		seen[name] = true
		if dst.Type().FieldByIndex(index).Tag.Get("from") == "env" {
			return fmt.Errorf("key %q is set by %s only, not by a file", full, envName(full))
		}
		if err := apply(dst.FieldByIndex(index), node.Content[i+1], full, set); err != nil {
			return err
		}
	}
	return nil
}

// typeMatches rejects the silent conversions of the YAML decoder, such as
// 1.0 into an integer or a list element left empty.
func typeMatches(t reflect.Type, node *yaml.Node) bool {
	if node.Kind == yaml.AliasNode {
		node = node.Alias
	}
	switch t.Kind() {
	case reflect.Slice:
		return node.Kind == yaml.SequenceNode &&
			!slices.ContainsFunc(node.Content, func(n *yaml.Node) bool { return !typeMatches(t.Elem(), n) })
	case reflect.Int, reflect.Int64, reflect.Uint16:
		return node.ShortTag() == "!!int"
	case reflect.Float64:
		return node.ShortTag() == "!!int" || node.ShortTag() == "!!float"
	case reflect.Bool:
		return node.ShortTag() == "!!bool"
	case reflect.String:
		return node.Kind == yaml.ScalarNode && node.ShortTag() != "!!null"
	default:
		return false // add the kind here together with the first setting that needs it
	}
}

// fieldsOf maps YAML keys of a struct to field indexes, following inline
// embedded structs.
func fieldsOf(t reflect.Type) map[string][]int {
	fields := map[string][]int{}
	for i := range t.NumField() {
		f := t.Field(i)
		name, opts, _ := strings.Cut(f.Tag.Get("yaml"), ",")
		switch {
		case name == "-":
		case opts == "inline":
			for k, index := range fieldsOf(f.Type) {
				fields[k] = append([]int{i}, index...)
			}
		default:
			fields[name] = []int{i}
		}
	}
	return fields
}

// envName is the variable that overrides the setting with the key path. It is
// the path in upper case, joined with "_"; dots inside a key become "_" too, so
// kafka.partitions "requests.sample" is DSP_KAFKA_PARTITIONS_REQUESTS_SAMPLE.
func envName(path string) string {
	return envPrefix + strings.ToUpper(strings.ReplaceAll(path, ".", "_"))
}

// setting is one value of the tree, not a section.
type setting struct {
	key      string // the path in the files, for example "model.ftrl.alpha"
	value    reflect.Value
	optional bool // may be left unset
}

// settings lists the values of a tree in the order of the fields.
func settings(root reflect.Value) []setting {
	var all []setting
	var walk func(v reflect.Value, path string, optional bool)
	walk = func(v reflect.Value, path string, optional bool) {
		if v.Kind() != reflect.Struct {
			all = append(all, setting{path, v, optional})
			return
		}
		fields := fieldsOf(v.Type())
		for _, key := range slices.SortedFunc(maps.Keys(fields), func(a, b string) int {
			return slices.Compare(fields[a], fields[b])
		}) {
			tag := v.Type().FieldByIndex(fields[key]).Tag
			full := key
			if path != "" {
				full = path + "." + key
			}
			walk(v.FieldByIndex(fields[key]), full,
				optional || tag.Get("optional") == "true" || tag.Get("from") == "env")
		}
	}
	walk(root, "", false)
	return all
}

// envKeys maps a variable name to the setting it overrides.
func envKeys(root reflect.Value) map[string]reflect.Value {
	keys := map[string]reflect.Value{}
	for _, s := range settings(root) {
		keys[envName(s.key)] = s.value
	}
	return keys
}

func applyEnv(cfg *Config, vars map[string]string, set map[string]bool) error {
	secrets := reflect.ValueOf(&cfg.Secrets).Elem()
	for i := range secrets.NumField() {
		name := secrets.Type().Field(i).Tag.Get("env")
		if value, ok := vars[name]; ok {
			secrets.Field(i).SetString(value)
			delete(vars, name)
		}
	}

	keys := envKeys(reflect.ValueOf(cfg).Elem())
	names := make([]string, 0, len(vars))
	for name := range vars {
		names = append(names, name)
	}
	slices.Sort(names) // the reported error must not depend on map order
	for _, name := range names {
		dst, ok := keys[name]
		if !ok {
			return fmt.Errorf("unknown environment variable %s", name)
		}
		if dst.Kind() == reflect.String {
			dst.SetString(vars[name]) // taken as is, not parsed as YAML
			set[name] = true
			continue
		}
		node, err := parse([]byte(vars[name]))
		if err != nil || node == nil || apply(dst, node, name, map[string]bool{}) != nil {
			return fmt.Errorf("environment variable %s: expected %s", name, dst.Type())
		}
		set[name] = true
	}
	return nil
}
