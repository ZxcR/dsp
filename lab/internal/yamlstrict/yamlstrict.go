// Package yamlstrict decodes a YAML node into a struct and names the key of
// every mistake: an unknown key, a missing key, a key given twice, a value of
// the wrong type. A field is required unless its tag says ",optional".
package yamlstrict

import (
	"bytes"
	"encoding"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

// Parse returns the root of a YAML document, which must be a mapping.
func Parse(data []byte) (*yaml.Node, error) {
	var doc yaml.Node
	dec := yaml.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("not YAML: %w", err)
	}
	if len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("want a mapping of keys")
	}
	var second yaml.Node
	if err := dec.Decode(&second); !errors.Is(err, io.EOF) {
		return nil, errors.New("want one YAML document")
	}
	return Clone(doc.Content[0]), nil
}

// Clone copies a node and replaces aliases by what they point to, so that the
// copy can be changed.
func Clone(n *yaml.Node) *yaml.Node {
	for n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	c := *n
	c.Anchor = ""
	c.Content = make([]*yaml.Node, len(n.Content))
	for i, child := range n.Content {
		c.Content[i] = Clone(child)
	}
	return &c
}

// Get returns the value of key in the mapping, or nil.
func Get(m *yaml.Node, key string) *yaml.Node {
	if m == nil || m.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Value == key {
			return m.Content[i+1]
		}
	}
	return nil
}

// Set replaces the value at path, creating the mappings on the way.
func Set(m *yaml.Node, path []string, value *yaml.Node) error {
	for i, key := range path {
		if m.Kind != yaml.MappingNode {
			return fmt.Errorf("%s is not a section", strings.Join(path[:i], "."))
		}
		next := Get(m, key)
		if i == len(path)-1 {
			if next != nil {
				*next = *value
			} else {
				m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, value)
			}
			return nil
		}
		if next == nil {
			next = &yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}
			m.Content = append(m.Content, &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: key}, next)
		}
		m = next
	}
	return errors.New("empty key")
}

// Decode fills out, a pointer, from the node. path is the name of the node in
// error messages.
func Decode(n *yaml.Node, path string, out any) error {
	return decode(n, path, reflect.ValueOf(out).Elem())
}

func join(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func decode(n *yaml.Node, path string, v reflect.Value) error {
	for n.Kind == yaml.AliasNode {
		n = n.Alias
	}
	if v.Type() == reflect.TypeFor[yaml.Node]() {
		v.Set(reflect.ValueOf(*Clone(n)))
		return nil
	}
	if n.Tag == "!!null" {
		return fmt.Errorf("%s: no value", path)
	}
	if u, ok := v.Addr().Interface().(encoding.TextUnmarshaler); ok {
		if n.Kind != yaml.ScalarNode {
			return fmt.Errorf("%s: want one value", path)
		}
		if err := u.UnmarshalText([]byte(n.Value)); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		return nil
	}
	switch v.Kind() {
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
		return decode(n, path, v.Elem())
	case reflect.Struct:
		return decodeStruct(n, path, v)
	case reflect.Map:
		return decodeMap(n, path, v)
	case reflect.Slice, reflect.Array:
		if n.Kind != yaml.SequenceNode {
			return fmt.Errorf("%s: want a list", path)
		}
		if v.Kind() == reflect.Slice {
			v.Set(reflect.MakeSlice(v.Type(), len(n.Content), len(n.Content)))
		} else if len(n.Content) != v.Len() {
			return fmt.Errorf("%s: want %d values, got %d", path, v.Len(), len(n.Content))
		}
		for i, child := range n.Content {
			if err := decode(child, path+"["+strconv.Itoa(i)+"]", v.Index(i)); err != nil {
				return err
			}
		}
		return nil
	default:
		return decodeScalar(n, path, v)
	}
}

// decodeScalar checks the tag first: yaml would quietly turn 1.5 or "1" into
// something close.
func decodeScalar(n *yaml.Node, path string, v reflect.Value) error {
	if n.Kind != yaml.ScalarNode {
		return fmt.Errorf("%s: want one value", path)
	}
	want, ok := "", false
	switch {
	case v.Kind() == reflect.String:
		want, ok = "a string", n.Tag == "!!str"
	case v.Kind() == reflect.Bool:
		want, ok = "true or false", n.Tag == "!!bool"
	case v.CanInt() || v.CanUint():
		want, ok = "a whole number", n.Tag == "!!int"
	case v.CanFloat():
		want, ok = "a number", n.Tag == "!!int" || n.Tag == "!!float"
	}
	if !ok || n.Decode(v.Addr().Interface()) != nil {
		return fmt.Errorf("%s: want %s", path, want)
	}
	if v.CanFloat() && (math.IsNaN(v.Float()) || math.IsInf(v.Float(), 0)) {
		return fmt.Errorf("%s: want a finite number", path)
	}
	return nil
}

func decodeStruct(n *yaml.Node, path string, v reflect.Value) error {
	if n.Kind != yaml.MappingNode {
		return fmt.Errorf("%s: want a section of keys", path)
	}
	t := v.Type()
	var names []string
	for i := range t.NumField() {
		name, _, _ := strings.Cut(t.Field(i).Tag.Get("yaml"), ",")
		names = append(names, name)
	}
	// Unknown keys first: a misspelled key is reported by its own name, not as
	// the missing one.
	if err := eachKey(n, path, func(key string, _ *yaml.Node) error {
		if !slices.Contains(names, key) {
			return fmt.Errorf("%s: unknown key", join(path, key))
		}
		return nil
	}); err != nil {
		return err
	}
	for i := range t.NumField() {
		_, option, _ := strings.Cut(t.Field(i).Tag.Get("yaml"), ",")
		child := Get(n, names[i])
		if child == nil {
			if option != "optional" {
				return fmt.Errorf("%s: missing key", join(path, names[i]))
			}
			continue
		}
		if err := decode(child, join(path, names[i]), v.Field(i)); err != nil {
			return err
		}
	}
	return nil
}

func decodeMap(n *yaml.Node, path string, v reflect.Value) error {
	if n.Kind != yaml.MappingNode {
		return fmt.Errorf("%s: want a section of keys", path)
	}
	v.Set(reflect.MakeMap(v.Type()))
	return eachKey(n, path, func(key string, child *yaml.Node) error {
		k := reflect.New(v.Type().Key()).Elem()
		if k.Kind() == reflect.Int {
			i, err := strconv.Atoi(key)
			if err != nil {
				return fmt.Errorf("%s: want a number as the key", join(path, key))
			}
			k.SetInt(int64(i))
		} else {
			k.SetString(key)
		}
		value := reflect.New(v.Type().Elem()).Elem()
		if err := decode(child, join(path, key), value); err != nil {
			return err
		}
		v.SetMapIndex(k, value)
		return nil
	})
}

func eachKey(n *yaml.Node, path string, do func(string, *yaml.Node) error) error {
	seen := map[string]bool{}
	for i := 0; i+1 < len(n.Content); i += 2 {
		key := n.Content[i].Value
		if seen[key] {
			return fmt.Errorf("%s: key given twice", join(path, key))
		}
		seen[key] = true
		if err := do(key, n.Content[i+1]); err != nil {
			return err
		}
	}
	return nil
}
