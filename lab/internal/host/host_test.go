package host

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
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
		cgroup + "/memory.stat":           file("anon 5\npswpin 11\npswpout 31\n"),
		"sys/devices/system/cpu/cpu0/topology/thread_siblings_list": file("0-1\n"),
		"sys/devices/system/cpu/cpu1/topology/thread_siblings_list": file("0-1\n"),
		"sys/devices/system/cpu/cpu8/topology/thread_siblings_list": file("8,18\n"),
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
		// idle 500 and iowait 30 ticks.
		if c := s.Cores[0]; c.Idle != 5300*time.Millisecond {
			t.Error("core 0", c)
		}
		if len(s.Cores) != 2 || s.Cores[11].Idle != 0 {
			t.Error("cores", s.Cores)
		}
		g := s.Groups["abc"]
		if g.SwapPages != 42 || !slices.Equal(s.Siblings[8], []int{8, 18}) || !slices.Equal(s.Siblings[0], []int{0, 1}) {
			t.Error(g.SwapPages, s.Siblings)
		}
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
		dir + "/memory.stat":           "memory.stat",
		"sys/devices/system/cpu/cpu8/topology/thread_siblings_list": "topology of core 8",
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
	// Each reading of the clock is one second later, so a chunk takes one second.
	var reads atomic.Int64
	clock := func() time.Time { return time.Unix(reads.Add(1), 0) }
	rate, err := Control(t.Context(), []int{0}, clock)
	if err != nil {
		t.Skip("the test may not choose its core here: ", err)
	}
	if rate != (Speed{Rate: controlChunk, Median: controlChunk}) || time.Duration(reads.Load()-1)*time.Second != controlSpan {
		t.Error(rate, reads.Load())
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

func TestControlRateSeesASlowdown(t *testing.T) {
	// Most chunks of a core take the usual time, some were interrupted, some
	// were lucky.
	core := func(usual time.Duration) []time.Duration {
		var out []time.Duration
		for i := range 100 {
			switch i % 10 {
			case 0:
				out = append(out, 3*usual)
			case 1:
				out = append(out, usual/2)
			default:
				out = append(out, usual)
			}
		}
		return out
	}
	rate := func(usual ...time.Duration) float64 {
		var cores [][]time.Duration
		for _, u := range usual {
			cores = append(cores, core(u))
		}
		r, err := controlRate(cores)
		if err != nil {
			t.Fatal(err)
		}
		return r.Rate
	}
	base := rate(4*time.Millisecond, 4*time.Millisecond)
	if base != 2*controlChunk/0.004 {
		t.Error("base", base)
	}
	all := rate(4400*time.Microsecond, 4400*time.Microsecond)
	if diff := (base - all) / base; diff < 0.09 || diff > 0.1 {
		t.Error("both cores slower by 10 %:", diff)
	}
	one := rate(4*time.Millisecond, 5*time.Millisecond)
	if diff := (base - one) / base; diff < 0.099 || diff > 0.101 {
		t.Error("one core of two slower by 25 %:", diff)
	}
	// The percentile and the median are told apart.
	uneven, err := controlRate([][]time.Duration{{2 * time.Millisecond, 4 * time.Millisecond, 5 * time.Millisecond, 5 * time.Millisecond}})
	if err != nil || uneven != (Speed{Rate: controlChunk / 0.004, Median: controlChunk / 0.005}) {
		t.Error(uneven, err)
	}
	if _, err := controlRate([][]time.Duration{nil}); err == nil {
		t.Error("no chunks")
	}
}
