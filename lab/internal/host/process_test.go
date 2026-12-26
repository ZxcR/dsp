package host

import (
	"bufio"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// allowed is Cpus_allowed_list of every thread of the process.
func allowed(t *testing.T) []string {
	t.Helper()
	tasks, err := os.ReadDir("/proc/self/task")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, task := range tasks {
		f, err := os.Open("/proc/self/task/" + task.Name() + "/status")
		if err != nil {
			continue // the thread has ended
		}
		for s := bufio.NewScanner(f); s.Scan(); {
			if list, ok := strings.CutPrefix(s.Text(), "Cpus_allowed_list:"); ok {
				out = append(out, strings.TrimSpace(list))
			}
		}
		_ = f.Close()
	}
	return out
}

func TestConfine(t *testing.T) {
	before := allowed(t)[0]
	first, _, _ := strings.Cut(before, "-")
	first, _, _ = strings.Cut(first, ",")
	core, err := strconv.Atoi(first)
	if err != nil {
		t.Fatal(before)
	}
	if first == before {
		t.Skip("one core: nothing to keep off")
	}
	restore, err := Confine([]int{core})
	if err != nil {
		t.Fatal(err)
	}
	defer restore()
	for _, list := range allowed(t) {
		if strings.HasPrefix(list, first+"-") || strings.HasPrefix(list, first+",") || list == first {
			t.Fatal("a thread may run on the core:", list)
		}
	}
	restore()
	if got := allowed(t); slices.ContainsFunc(got, func(list string) bool { return list != before }) {
		t.Error("not restored:", got, before)
	}
}

func TestConfineToNothing(t *testing.T) {
	all := make([]int, 4096)
	for i := range all {
		all[i] = i
	}
	before := allowed(t)[0]
	if _, err := Confine(all); err == nil || allowed(t)[0] != before {
		t.Error(err)
	}
}

func TestProcessCPU(t *testing.T) {
	a, err := ProcessCPU()
	if err != nil {
		t.Fatal(err)
	}
	if b, err := ProcessCPU(); err != nil || b < a {
		t.Error(a, b, err)
	}
}
