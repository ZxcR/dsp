// Package host reads what tells whether a measurement on this machine can be
// trusted: swap and the busy time of the cores from /proc, memory and processor
// time of the containers from their cgroups, and a control calculation.
// Nothing that cannot be read is taken for zero.
package host

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"time"
)

// Tick is the unit of /proc/stat, USER_HZ, which is 100 on every Linux ABI.
const Tick = 10 * time.Millisecond

// Core is the time of one logical core since the start of the machine.
type Core struct {
	// Idle is idle and iowait. The busy time of a span is the span less the
	// growth of Idle: the other columns of /proc/stat are sampled at the tick
	// (CONFIG_TICK_CPU_ACCOUNTING) and do not add up to the exact usage_usec of
	// the cgroups, while idle time is measured exactly by the tickless kernel.
	Idle time.Duration
}

// Cgroup is the group of one container.
type Cgroup struct {
	CPU time.Duration // usage_usec since the group was made
	// CPUs are the logical cores it may run on.
	CPUs []int
	// AtLimit, OOM and OOMKill count the events of memory.events: max, oom,
	// oom_kill.
	AtLimit, OOM, OOMKill uint64
	Memory                int64 // bytes now
	Peak                  int64 // bytes, 0 if the kernel does not tell
	// SwapPages are pswpin and pswpout of memory.stat: the pages of this group.
	SwapPages uint64
}

// Sample is one reading.
type Sample struct {
	SwapPages uint64 // pswpin and pswpout of the whole machine
	Cores     map[int]Core
	Groups    map[string]Cgroup // by the id of the container
	// Siblings are the logical cores of the physical core of each core of a
	// group, itself among them.
	Siblings map[int][]int
}

// Host reads from FS, the root of the machine.
type Host struct{ FS fs.FS }

// Read takes one sample. The error names every source that could not be read;
// what it was about is missing from the sample.
func (h Host) Read(containers []string) (Sample, error) {
	s := Sample{Groups: map[string]Cgroup{}, Siblings: map[int][]int{}}
	var failed []error
	var err error
	if s.SwapPages, err = h.swap(); err != nil {
		failed = append(failed, fmt.Errorf("swap: %w", err))
	}
	if s.Cores, err = h.cores(); err != nil {
		failed = append(failed, fmt.Errorf("busy time of the cores: %w", err))
	}
	for _, id := range containers {
		g, err := h.cgroup(id)
		if err != nil {
			failed = append(failed, fmt.Errorf("cgroup of container %.12s: %w", id, err))
			continue
		}
		s.Groups[id] = g
		for _, core := range g.CPUs {
			if _, ok := s.Siblings[core]; ok {
				continue
			}
			list, err := h.siblings(core)
			if err != nil {
				failed = append(failed, fmt.Errorf("topology of core %d: %w", core, err))
				continue
			}
			s.Siblings[core] = list
		}
	}
	return s, errors.Join(failed...)
}

// CPUModel is "model name" of /proc/cpuinfo.
func (h Host) CPUModel() (string, error) {
	data, err := fs.ReadFile(h.FS, "proc/cpuinfo")
	if err != nil {
		return "", err
	}
	for line := range strings.Lines(string(data)) {
		if name, value, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(name) == "model name" {
			return strings.TrimSpace(value), nil
		}
	}
	return "", errors.New("/proc/cpuinfo has no model name")
}

// fields reads "name value..." lines.
func (h Host) fields(name string) (map[string][]string, error) {
	data, err := fs.ReadFile(h.FS, name)
	if err != nil {
		return nil, err
	}
	out := map[string][]string{}
	lines := bufio.NewScanner(bytes.NewReader(data))
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		if f := strings.Fields(lines.Text()); len(f) > 1 {
			out[f[0]] = f[1:]
		}
	}
	return out, lines.Err()
}

func number(m map[string][]string, key string) (uint64, error) {
	v, ok := m[key]
	if !ok {
		return 0, fmt.Errorf("no %s", key)
	}
	return strconv.ParseUint(v[0], 10, 64)
}

func (h Host) siblings(core int) ([]int, error) {
	data, err := fs.ReadFile(h.FS, "sys/devices/system/cpu/cpu"+strconv.Itoa(core)+"/topology/thread_siblings_list")
	if err != nil {
		return nil, err
	}
	return cpuList(strings.TrimSpace(string(data)))
}

func (h Host) swap() (uint64, error) {
	return h.swapPages("proc/vmstat")
}

// swapPages adds up pswpin and pswpout of a file of counters.
func (h Host) swapPages(name string) (uint64, error) {
	m, err := h.fields(name)
	if err != nil {
		return 0, err
	}
	in, err := number(m, "pswpin")
	if err != nil {
		return 0, err
	}
	out, err := number(m, "pswpout")
	return in + out, err
}

func (h Host) cores() (map[int]Core, error) {
	m, err := h.fields("proc/stat")
	if err != nil {
		return nil, err
	}
	out := map[int]Core{}
	for name, values := range m {
		id, ok := strings.CutPrefix(name, "cpu")
		n, err := strconv.Atoi(id)
		if !ok || err != nil {
			continue
		}
		// user nice system idle iowait irq softirq steal
		if len(values) < 8 {
			return nil, fmt.Errorf("%s: too few columns", name)
		}
		var v [8]time.Duration
		for i := range v {
			ticks, err := strconv.ParseUint(values[i], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", name, err)
			}
			v[i] = time.Duration(ticks) * Tick
		}
		out[n] = Core{Idle: v[3] + v[4]}
	}
	if len(out) == 0 {
		return nil, errors.New("/proc/stat has no cores")
	}
	return out, nil
}

// cgroup reads the group of a container, with the driver cgroupfs or systemd.
func (h Host) cgroup(id string) (Cgroup, error) {
	if id == "" || strings.ContainsAny(id, "/.") {
		return Cgroup{}, errors.New("not an id of a container")
	}
	dir := "sys/fs/cgroup/docker/" + id
	if _, err := fs.Stat(h.FS, dir+"/cpu.stat"); err != nil {
		dir = "sys/fs/cgroup/system.slice/docker-" + id + ".scope"
	}
	var g Cgroup
	cpu, err := h.fields(dir + "/cpu.stat")
	if err != nil {
		return g, err
	}
	usec, err := number(cpu, "usage_usec")
	if err != nil {
		return g, err
	}
	g.CPU = time.Duration(usec) * time.Microsecond
	events, err := h.fields(dir + "/memory.events")
	if err != nil {
		return g, err
	}
	for key, to := range map[string]*uint64{"max": &g.AtLimit, "oom": &g.OOM, "oom_kill": &g.OOMKill} {
		if *to, err = number(events, key); err != nil {
			return g, err
		}
	}
	if g.Memory, err = h.integer(dir + "/memory.current"); err != nil {
		return g, err
	}
	if g.SwapPages, err = h.swapPages(dir + "/memory.stat"); err != nil {
		return g, fmt.Errorf("memory.stat: %w", err)
	}
	// Since kernel 5.19; a report without it is still right.
	g.Peak, _ = h.integer(dir + "/memory.peak")
	data, err := fs.ReadFile(h.FS, dir+"/cpuset.cpus.effective")
	if err != nil {
		return g, err
	}
	g.CPUs, err = cpuList(strings.TrimSpace(string(data)))
	return g, err
}

func (h Host) integer(name string) (int64, error) {
	data, err := fs.ReadFile(h.FS, name)
	if err != nil {
		return 0, err
	}
	return strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
}

// cpuList reads "0-1,8".
func cpuList(text string) ([]int, error) {
	var out []int
	for part := range strings.SplitSeq(text, ",") {
		from, to, ranged := strings.Cut(part, "-")
		a, err := strconv.Atoi(from)
		b := a
		if err == nil && ranged {
			b, err = strconv.Atoi(to)
		}
		if err != nil || a < 0 || b < a || b > 4096 {
			return nil, fmt.Errorf("%q is not a list of cores", text)
		}
		for i := a; i <= b; i++ {
			out = append(out, i)
		}
	}
	return out, nil
}
