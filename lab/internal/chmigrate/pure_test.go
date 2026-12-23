package chmigrate

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"dsp-lab/lab/migrations"
)

func TestEmbeddedMigrationsLoad(t *testing.T) {
	all, err := load(migrations.Files)
	if err != nil {
		t.Fatal(err)
	}
	if all[0].name != "0001_init.sql" || len(all[0].statements) != 2 ||
		!strings.Contains(all[0].statements[0], "CREATE DATABASE IF NOT EXISTS truth") ||
		!strings.HasPrefix(all[0].statements[1], "CREATE TABLE IF NOT EXISTS truth.auctions") {
		t.Errorf("%s: %q", all[0].name, all[0].statements)
	}
}

func TestSplit(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		want      []string
	}{
		{"two", "a;\n b ;", []string{"a", "b"}},
		{"no last semicolon", "a; b", []string{"a", "b"}},
		{"line comment", "a -- x; y\n, b;", []string{"a -- x; y\n, b"}},
		{"hash comment", "a # x; y\n#!z;\n;", []string{"a # x; y\n#!z;"}},
		{"block comment", "a /* x; */ b;", []string{"a /* x; */ b"}},
		{"comments only", "-- a;\n/* b; */ ;\n", nil},
		{"string", "a ';' b;", []string{"a ';' b"}},
		{"escaped quote", `'x\';y';z`, []string{`'x\';y'`, "z"}},
		{"doubled quote", "'x'';y';z", []string{"'x'';y'", "z"}},
		{"backslash at the end of a string", `'x\\';z`, []string{`'x\\'`, "z"}},
		{"identifiers", "`a;b` \"c;d\";e", []string{"`a;b` \"c;d\"", "e"}},
		{"quote in a comment", "a -- it's\n;b", []string{"a -- it's", "b"}},
		{"dashes in a string", "'--';b", []string{"'--'", "b"}},
	} {
		got, err := split(tc.sql)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("%s: %q %v, want %q", tc.name, got, err, tc.want)
		}
	}
	for _, bad := range []string{"'x;", "`x", "/* x;", "/* a /* b */ c */", "$$ a; $$"} {
		if got, err := split(bad); err == nil {
			t.Errorf("%q: no error, got %q", bad, got)
		}
	}
}

func TestLoadRefuses(t *testing.T) {
	sql := &fstest.MapFile{Data: []byte("SELECT 1")}
	for _, tc := range []struct {
		name  string
		files []string
		want  string
	}{
		{"nothing", nil, "no migrations"},
		{"bad name", []string{"init.sql"}, "init.sql"},
		{"repeat", []string{"0001_a.sql", "0001_b.sql"}, "0001_a.sql and 0001_b.sql have the same number"},
		{"hole", []string{"0001_a.sql", "0003_c.sql"}, "0002 is missing before 0003_c.sql"},
		{"no first", []string{"0002_b.sql"}, "0001 is missing"},
		{"zero", []string{"0000_a.sql", "0001_b.sql"}, "0001 is missing"},
	} {
		fsys := fstest.MapFS{}
		for _, name := range tc.files {
			fsys[name] = sql
		}
		if _, err := load(fsys); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	if _, err := load(files("-- nothing")); err == nil || !strings.Contains(err.Error(), "no statements") {
		t.Errorf("empty file: %v", err)
	}
}

func TestPlanRefuses(t *testing.T) {
	all, err := load(files("SELECT 1", "SELECT 2"))
	if err != nil {
		t.Fatal(err)
	}
	applied := func(i int) record {
		return record{version: all[i].version, name: all[i].name, checksum: all[i].checksum, applied: true}
	}
	newer := record{version: 3, name: "0003_n.sql", applied: true}
	other := applied(0)
	other.checksum = "0"
	for _, tc := range []struct {
		name    string
		records []record
		want    string
	}{
		{"hole in the journal", []record{applied(1)}, "0001_m.sql is not applied, but the later 0002_m.sql is"},
		{"newer without the last", []record{applied(0), newer}, "0002_m.sql is not applied, but the later 0003_n.sql"},
		{"changed file", []record{other}, "0001_m.sql was changed"},
		{"two records of a number", []record{applied(0), other}, "two different records"},
		{"partial newer", []record{applied(0), applied(1), {version: 3, name: "0003_n.sql"}}, "0003_n.sql stopped"},
	} {
		if _, _, err := plan(all, tc.records); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	done, unknown, err := plan(all, []record{applied(0), applied(1), newer})
	if err != nil || done != 2 || !slices.Equal(unknown, []string{"0003_n.sql"}) {
		t.Errorf("newer database: %d %q %v", done, unknown, err)
	}
}

func TestConfigFrom(t *testing.T) {
	const secret = "hunter2hunter2"
	good := []string{AddrSetting + "=ch:9000", UserSetting + "=lab", PasswordSetting + "=" + secret}
	cfg, err := ConfigFrom(good)
	if err != nil || cfg != (Config{"ch:9000", "lab", secret}) {
		t.Fatalf("%+v %v", cfg, err)
	}
	for i, name := range Settings {
		for _, environ := range [][]string{
			slices.Delete(slices.Clone(good), i, i+1),
			append(slices.Clone(good), name+"="),
		} {
			if _, err := ConfigFrom(environ); err == nil || !strings.Contains(err.Error(), name) ||
				strings.Contains(err.Error(), secret) {
				t.Errorf("%s: %v", name, err)
			}
		}
	}
	for _, addr := range []string{secret, ":9000", "ch:"} {
		_, err := ConfigFrom(append(slices.Clone(good), AddrSetting+"="+addr))
		if err == nil || !strings.Contains(err.Error(), AddrSetting) || strings.Contains(err.Error(), secret) {
			t.Errorf("address %q: %v", addr, err)
		}
	}
}

func TestRedactKeepsTheChain(t *testing.T) {
	base := errors.New("bad hunter2")
	err := redact(base, "hunter2")
	if err.Error() != "bad [hidden]" || !errors.Is(err, base) {
		t.Errorf("%v", err)
	}
}
