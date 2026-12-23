package migrate

import (
	"errors"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
)

func files(names ...string) fstest.MapFS {
	m := fstest.MapFS{}
	for _, name := range names {
		m[name] = &fstest.MapFile{Data: []byte("-- " + name)}
	}
	return m
}

func names(all []File) []string {
	var out []string
	for _, f := range all {
		out = append(out, f.Name)
	}
	return out
}

func TestLoad(t *testing.T) {
	all, err := Load(files("0002_b.sql", "0001_a.sql", "readme.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if got := names(all); !slices.Equal(got, []string{"0001_a.sql", "0002_b.sql"}) {
		t.Errorf("got %v", got)
	}
	if all[0].Version != 1 || all[0].SQL != "-- 0001_a.sql" || len(all[0].Checksum) != 64 {
		t.Errorf("got %+v", all[0])
	}

	for _, tt := range []struct {
		name  string
		files fs.FS
		want  string
	}{
		{"empty", files(), "no migrations"},
		{"bad name", files("1_a.sql"), "1_a.sql: the name must look like"},
		{"hole", files("0001_a.sql", "0003_c.sql"), "number 0002 is missing before 0003_c.sql"},
		{"no first", files("0002_b.sql"), "number 0001 is missing"},
		{"zero", files("0000_a.sql"), "number 0001 is missing"},
		{"repeat", files("0001_a.sql", "0001_b.sql"), "0001_a.sql and 0001_b.sql have the same number"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Load(tt.files)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("got %v, want %q", err, tt.want)
			}
		})
	}
}

func TestPlan(t *testing.T) {
	all, err := Load(files("0001_a.sql", "0002_b.sql", "0003_c.sql"))
	if err != nil {
		t.Fatal(err)
	}
	rec := func(i int) Record { return Record{all[i].Version, all[i].Name, all[i].Checksum} }
	newer := Record{4, "0004_d.sql", "x"}

	for _, tt := range []struct {
		name    string
		records []Record
		pending []string
		newer   []string
		err     string
	}{
		{"empty database", nil, []string{"0001_a.sql", "0002_b.sql", "0003_c.sql"}, nil, ""},
		{"part applied", []Record{rec(0)}, []string{"0002_b.sql", "0003_c.sql"}, nil, ""},
		{"all applied, any order", []Record{rec(2), rec(0), rec(1)}, nil, nil, ""},
		{"newer in the database", []Record{rec(0), rec(1), rec(2), newer}, nil, []string{"0004_d.sql"}, ""},
		{"changed", []Record{{1, "0001_a.sql", "other"}}, nil, nil, "0001_a.sql was changed"},
		{"renamed", []Record{{1, "0001_old.sql", all[0].Checksum}}, nil, nil, "0001_old.sql was applied, but the program has 0001_a.sql"},
		{"hole in the journal", []Record{rec(1)}, nil, nil, "0001_a.sql is not applied, but the later 0002_b.sql is"},
		{"newer above a hole", []Record{rec(0), newer}, nil, nil, "0002_b.sql is not applied, but the later 0004_d.sql is"},
		{"two records", []Record{rec(0), rec(0)}, nil, nil, "two different records of number 0001"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pending, newer, err := Plan(all, tt.records)
			if tt.err != "" {
				if err == nil || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("got %v, want %q", err, tt.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(names(pending), tt.pending) || !slices.Equal(newer, tt.newer) {
				t.Errorf("pending %v, newer %v", names(pending), newer)
			}
		})
	}
}

func TestRedact(t *testing.T) {
	cause := errors.New("login failed for hunter2")
	err := Redact(cause, "hunter2")
	if strings.Contains(err.Error(), "hunter2") || !errors.Is(err, cause) {
		t.Errorf("got %v", err)
	}
	if Redact(nil, "x") != nil || !errors.Is(Redact(cause, ""), cause) {
		t.Error("nil or empty secret changed the error")
	}
}
