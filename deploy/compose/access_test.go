package compose_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

type containers struct {
	ports   map[string]string // the lines of "docker port" by the service
	writers string            // the RW mounts, lines "service volume"
}

func rightContainers() containers {
	return containers{
		ports: map[string]string{
			"bidder":  "9090/tcp -> 127.0.0.1:19091",
			"lab":     "9090/tcp -> 127.0.0.1:19090",
			"control": "9090/tcp -> 127.0.0.1:19092\n8080/tcp -> 127.0.0.1:18080\n8081/tcp -> 127.0.0.1:18081",
			"grafana": "3000/tcp -> 127.0.0.1:13000",
		},
		writers: "control dsp-lab_snapshots\ncontrol dsp-lab_uploads-segments\nanalytics dsp-lab_raw-events\n" +
			"analytics dsp-lab_training\ntrainer dsp-lab_models\n",
	}
}

// checkAccess runs check-access.sh with a dc.sh and a docker that only answer
// what the checks of the ports and of the writers ask. The other checks fail on
// these answers, and that is not looked at. Every call of dc.sh is returned too.
func checkAccess(t *testing.T, c containers) (out, calls string) {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"check-access.sh", "check-lib.sh"} {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	ports := ""
	for service, lines := range c.ports {
		if err := os.WriteFile(filepath.Join(dir, "port-"+service), []byte(lines+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		ports = "cat \"" + dir + "/port-$2\" 2>/dev/null || :"
	}
	if err := os.WriteFile(filepath.Join(dir, "writers"), []byte(c.writers), 0o644); err != nil {
		t.Fatal(err)
	}
	for name, script := range map[string]string{
		"check-storage.sh": "exit 0",
		// The "id" of a container is the name of its service.
		"dc.sh": `echo "$*" >>"` + dir + `/calls"
case "$*" in
*"ps --services") printf '%s\n' bidder tracker lab control grafana postgres ;;
*"ps -aq "*) for last; do :; done; echo "$last" ;;
esac`,
		"docker": `case "$*" in
port*) ` + ports + ` ;;
"ps -aq --filter"*) echo any ;;
*".Mounts"*) cat "` + dir + `/writers" ;;
esac`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.Command("sh", filepath.Join(dir, "check-access.sh"))
	cmd.Env = append(os.Environ(), "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	output, _ := cmd.CombinedOutput()
	made, err := os.ReadFile(filepath.Join(dir, "calls"))
	if err != nil {
		t.Fatal(err)
	}
	return string(output), string(made)
}

// A port that another container publishes, one that is open beyond 127.0.0.1
// and a folder with another number of writers than one fail "make access".
func TestAccessPortsAndWriters(t *testing.T) {
	out, calls := checkAccess(t, rightContainers())
	for _, want := range []string{
		"ok   ports: bidder", "ok   ports: lab", "ok   ports: control", "ok   ports: grafana",
		"ok   ports: tracker publishes none", "ok   ports: postgres publishes none",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("no %q in:\n%s", want, out)
		}
	}
	// Each folder of TZ 3.3 with its writer: another one beside it, or none, fails.
	for folder, writer := range map[string]string{
		"snapshots": "control", "uploads/segments": "control", "raw/events": "analytics",
		"training": "analytics", "models": "trainer",
	} {
		name := "files: only " + writer + " has /var/lib/dsp/" + folder + " for writing"
		if !strings.Contains(out, "ok   "+name+"\n") {
			t.Errorf("no %q in:\n%s", name, out)
		}
		mount := writer + " dsp-lab_" + strings.ReplaceAll(folder, "/", "-") + "\n"
		for what, writers := range map[string]string{
			"a second writer": rightContainers().writers + "zzz" + strings.TrimPrefix(mount, writer),
			"no writer":       strings.Replace(rightContainers().writers, mount, "", 1),
		} {
			s := rightContainers()
			s.writers = writers
			if out, _ := checkAccess(t, s); !strings.Contains(out, "FAIL "+name+": ") {
				t.Errorf("%s of %s passes:\n%s", what, folder, out)
			}
		}
	}
	// Nothing is created: the stand is checked as it was started.
	if strings.Contains(calls, "create") || strings.Contains(out, "lab-seed") {
		t.Errorf("a container is made:\n%s", calls)
	}

	for name, c := range map[string]struct {
		change func(*containers)
		want   string
	}{
		"the gRPC of control is open": {func(c *containers) {
			c.ports["control"] = strings.Replace(c.ports["control"], "127.0.0.1:18081", "0.0.0.0:18081", 1)
		}, "FAIL ports: control:"},
		"the API of control on IPv6 too": {func(c *containers) {
			c.ports["control"] += "\n8080/tcp -> [::]:18080"
		}, "FAIL ports: control:"},
		"control publishes nothing": {func(c *containers) { delete(c.ports, "control") }, "FAIL ports: control:"},
		"another one publishes": {func(c *containers) {
			c.ports["tracker"] = "8080/tcp -> 127.0.0.1:8080"
		}, "FAIL ports: tracker publishes none:"},
		"grafana is open": {func(c *containers) {
			c.ports["grafana"] = "3000/tcp -> 0.0.0.0:13000"
		}, "FAIL ports: grafana:"},
	} {
		s := rightContainers()
		c.change(&s)
		if out, _ := checkAccess(t, s); !strings.Contains(out, c.want) {
			t.Errorf("%s: want %q:\n%s", name, c.want, out)
		}
	}
}
