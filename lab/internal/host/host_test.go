package host

import (
	"context"
	"slices"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func machine(cgroup string) fstest.MapFS {
	file := func(s string) *fstest.MapFile { return &fstest.MapFile{Data: []byte(s)} }
	return fstest.MapFS{
		"proc/vmstat":                     file("nr_free_pages 1\npswpin 3\npswpout 4\n"),
		"proc/stat":                       file("cpu  9 9 9 9 9 9 9 9\ncpu0 100 1 20 500 30 2 3 4 0 0\ncpu11 1 0 0 0 0 0 0 0 0 0\nintr 5 1\n"),
		"proc/cpuinfo":                    file("processor\t: 0\nmodel name\t: Some CPU @ 3GHz\n"),
		cgroup + "/cpu.stat":              file("usage_usec 1500000\nuser_usec 1\n"),
		cgroup + "/memory.events":         file("low 0\nhigh 0\nmax 7\noom 1\noom_kill 2\noom_group_kill 0\n"),
		cgroup + "/memory.current":        file("1048576\n"),
		cgroup + "/memory.peak":           file("2097152\n"),
		cgroup + "/cpuset.cpus.effective": file("0-1,8\n"),
	}
}

func TestRead(t *testing.T) {
	for _, dir := range []string{"sys/fs/cgroup/docker/abc", "sys/fs/cgroup/system.slice/docker-abc.scope"} {
		h := Host{machine(dir)}
		s, err := h.Read([]string{"abc"})
		if err != nil {
			t.Fatal(err)
		}
		if s.SwapPages != 7 {
			t.Error("swap", s.SwapPages)
		}
		// user 100 + nice 1 + system 20 + steal 4 ticks; irq 2 and softirq 3
		// are busy too; idle and iowait are not.
		if c := s.Cores[0]; c.Tasks != 1250*time.Millisecond || c.Busy != 1300*time.Millisecond {
			t.Error("core 0", c)
		}
		if len(s.Cores) != 2 || s.Cores[11].Busy != Tick {
			t.Error("cores", s.Cores)
		}
		g := s.Groups["abc"]
		if g.CPU != 1500*time.Millisecond || g.AtLimit != 7 || g.OOM != 1 || g.OOMKill != 2 ||
			g.Memory != 1<<20 || g.Peak != 2<<20 || !slices.Equal(g.CPUs, []int{0, 1, 8}) {
			t.Errorf("%+v", g)
		}
		if model, err := h.CPUModel(); err != nil || model != "Some CPU @ 3GHz" {
			t.Error(model, err)
		}
	}
}

// Every source that is not there is named: nothing is taken for zero.
func TestUnreadable(t *testing.T) {
	const dir = "sys/fs/cgroup/docker/abc"
	for file, want := range map[string]string{
		"proc/vmstat":                  "swap",
		"proc/stat":                    "busy time",
		dir + "/cpu.stat":              "cgroup of container abc",
		dir + "/memory.events":         "cgroup of container abc",
		dir + "/memory.current":        "cgroup of container abc",
		dir + "/cpuset.cpus.effective": "cgroup of container abc",
	} {
		for _, broken := range []*fstest.MapFile{nil, {Data: []byte("nonsense\n")}} {
			m := machine(dir)
			if broken == nil {
				delete(m, file)
			} else {
				m[file] = broken
			}
			if _, err := (Host{m}).Read([]string{"abc"}); err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("%s broken: %v, want %q", file, err, want)
			}
		}
	}
	if _, err := (Host{machine(dir)}).Read([]string{"../x"}); err == nil {
		t.Error("an id with a path is taken")
	}
}

// The real calculation runs; its speed is not asserted.
func TestControl(t *testing.T) {
	if testing.Short() {
		t.Skip("takes processor time")
	}
	at := time.Unix(0, 0)
	rate, err := Control(t.Context(), []int{0}, func() time.Time { at = at.Add(time.Second); return at })
	if err != nil {
		t.Skip("the test may not choose its core here: ", err)
	}
	if rate != controlBlocks {
		t.Error(rate)
	}
	if _, err := Control(t.Context(), nil, time.Now); err == nil {
		t.Error("no cores")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Control(ctx, []int{0}, time.Now); err == nil {
		t.Error("cancelled")
	}
}
