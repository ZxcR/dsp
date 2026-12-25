package api

import (
	"maps"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

type ref struct {
	Ref string `yaml:"$ref"`
}

type content map[string]struct {
	Schema ref `yaml:"schema"`
}

type operation struct {
	Parameters  []ref `yaml:"parameters"`
	RequestBody *struct {
		Content content `yaml:"content"`
	} `yaml:"requestBody"`
	Responses map[string]struct {
		Ref     string  `yaml:"$ref"`
		Content content `yaml:"content"`
	} `yaml:"responses"`
}

type document struct {
	Paths      map[string]map[string]yaml.Node `yaml:"paths"`
	Components struct {
		Schemas map[string]struct {
			Properties map[string]yaml.Node `yaml:"properties"`
		} `yaml:"schemas"`
	} `yaml:"components"`
}

// jsonNames are the names of the fields a type has in JSON.
func jsonNames(t reflect.Type) []string {
	var names []string
	for i := range t.NumField() {
		f := t.Field(i)
		if f.Anonymous {
			names = append(names, jsonNames(f.Type)...)
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name == "" {
			name = "?" + f.Name // every field of the API names itself
		}
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// The paths, methods, bodies and fields of api/rest/openapi.yaml are those of
// the code.
func TestDescriptionMatchesTheCode(t *testing.T) {
	data, err := os.ReadFile("../../../../api/rest/openapi.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var doc document
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}

	described := map[string]operation{}
	for path, item := range doc.Paths {
		for method, node := range item {
			if method == "parameters" {
				continue
			}
			var op operation
			if err := node.Decode(&op); err != nil {
				t.Fatal(err)
			}
			described[strings.ToUpper(method)+" "+path] = op
		}
	}
	var inCode []string
	for _, r := range routes {
		inCode = append(inCode, r.method+" "+r.path)
	}
	slices.Sort(inCode)
	if got := slices.Sorted(maps.Keys(described)); !slices.Equal(got, inCode) {
		t.Fatalf("described:\n%s\nin code:\n%s", strings.Join(got, "\n"), strings.Join(inCode, "\n"))
	}

	schemas := map[string]reflect.Type{}
	// The schema of the description that stands for each type of the code.
	name := func(c content, value any, where string) {
		t.Helper()
		got := strings.TrimPrefix(c["application/json"].Schema.Ref, "#/components/schemas/")
		switch {
		case value == nil && got != "":
			t.Errorf("%s: described %s, the code has none", where, got)
		case value != nil && got == "":
			t.Errorf("%s: not described", where)
		case value != nil:
			typ := reflect.TypeOf(value)
			if old, ok := schemas[got]; ok && old != typ {
				t.Errorf("%s: schema %s stands for %s and %s", where, got, old, typ)
			}
			schemas[got] = typ
		}
	}
	for _, r := range routes {
		key := r.method + " " + r.path
		op := described[key]
		var request content
		if op.RequestBody != nil {
			request = op.RequestBody.Content
		}
		if _, text := request["text/plain"]; !text {
			name(request, r.request, key+" request")
		}
		name(op.Responses[strconv.Itoa(r.status)].Content, r.response, key+" response")
		if _, ok := op.Responses[strconv.Itoa(r.status)]; !ok {
			t.Errorf("%s: status %d is not described", key, r.status)
		}
		ifMatch := slices.Contains(op.Parameters, ref{"#/components/parameters/IfMatch"})
		if ifMatch != r.ifMatch {
			t.Errorf("%s: If-Match described %v, in code %v", key, ifMatch, r.ifMatch)
		}
		_, forbidden := op.Responses["403"]
		if forbidden != r.admin {
			t.Errorf("%s: 403 described %v, admin only %v", key, forbidden, r.admin)
		}
		_, required := op.Responses["428"]
		if required != r.ifMatch {
			t.Errorf("%s: 428 described %v", key, required)
		}
	}

	schemas["Targeting"] = reflect.TypeOf(campaignBody.Targeting)
	schemas["CampaignList"] = reflect.TypeOf(CampaignList{})
	schemas["Problem"] = reflect.TypeOf(Problem{})
	for schema, described := range doc.Components.Schemas {
		typ, ok := schemas[schema]
		if !ok {
			t.Errorf("schema %s stands for no type of the code", schema)
			continue
		}
		if got, want := slices.Sorted(maps.Keys(described.Properties)), jsonNames(typ); !slices.Equal(got, want) {
			t.Errorf("schema %s has %v, the type %s has %v", schema, got, typ, want)
		}
	}
	if len(schemas) != len(doc.Components.Schemas) {
		t.Errorf("%d types, %d schemas", len(schemas), len(doc.Components.Schemas))
	}
}
