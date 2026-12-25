package orch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Command runs a program and returns its standard output.
type Command func(ctx context.Context, name string, args ...string) ([]byte, error)

// readyWait is how long "up --wait" waits for the health checks.
const readyWait = 180 * time.Second

// markLabel is the label of a container made with Service.Mark.
const markLabel = "dsp.lab.mark"

// killWait is how long a cancelled command has to end after SIGTERM.
var killWait = 10 * time.Second

// Exec is the Command that runs a real program. It never quotes what the program
// wrote to standard error: that may hold the values of the file of secrets.
func Exec(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	// docker compose is a child of docker: the whole group is ended, and a
	// child that holds the output does not hold the caller.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM) }
	cmd.WaitDelay = killWait
	out, err := cmd.Output()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	var exit *exec.ExitError
	if ctx.Err() == nil && errors.As(err, &exit) {
		err = errors.New("exit status " + strconv.Itoa(exit.ExitCode()))
	}
	return out, err
}

// Compose is the Orchestrator of Docker Compose.
type Compose struct {
	// Script is deploy/compose/dc.sh, which passes the secrets itself.
	Script string
	Run    Command
	// Dir keeps the file of replacements of the last call.
	Dir string
}

func (c *Compose) compose(ctx context.Context, what string, args ...string) ([]byte, error) {
	out, err := c.Run(ctx, c.Script, args...)
	if err != nil {
		return nil, fmt.Errorf("docker compose %s: %w (see make diag and make logs SVC=<name>)", what, err)
	}
	return out, nil
}

const inspectFormat = `{{index .Config.Labels "com.docker.compose.service"}}|{{.Id}}|{{.Config.Image}}|` +
	`{{.Image}}|{{.State.StartedAt}}|{{.RestartCount}}|{{index .Config.Labels "` + markLabel + `"}}`

// Containers are the running ones of the project.
func (c *Compose) Containers(ctx context.Context) ([]Container, error) {
	out, err := c.compose(ctx, "ps", "ps", "-q")
	if err != nil {
		return nil, err
	}
	ids := strings.Fields(string(out))
	if len(ids) == 0 {
		return nil, errors.New("no container of the stand is running: make up first")
	}
	// Only these fields: the environment of a container holds its secrets.
	out, err = c.Run(ctx, "docker", append([]string{"inspect", "--format", inspectFormat}, ids...)...)
	if err != nil {
		return nil, fmt.Errorf("docker inspect: %w", err)
	}
	var list []Container
	for line := range strings.Lines(string(out)) {
		f := strings.Split(strings.TrimSpace(line), "|")
		if len(f) != 7 {
			return nil, errors.New("docker inspect: unexpected output")
		}
		restarts, err := strconv.Atoi(f[5])
		if err != nil {
			return nil, errors.New("docker inspect: unexpected output")
		}
		list = append(list, Container{Service: f[0], ID: f[1], Image: f[2], ImageID: f[3], Started: f[4], Restart: restarts, Mark: f[6]})
	}
	slices.SortFunc(list, func(a, b Container) int { return strings.Compare(a.Service, b.Service) })
	return list, nil
}

// ImageID asks the machine only: nothing is pulled.
func (c *Compose) ImageID(ctx context.Context, ref string) (string, error) {
	out, err := c.Run(ctx, "docker", "image", "inspect", "--format", "{{.Id}}", ref)
	if err != nil {
		return "", fmt.Errorf("no image %s on this machine (make up builds the images): %w", ref, err)
	}
	return strings.TrimSpace(string(out)), nil
}

// override writes the replacements as a file of Compose and returns the flags
// that add it. No image of a named service is ever pulled: ours are built here,
// and a missing one is an error.
func (c *Compose) override(services []Service) ([]string, error) {
	type entry struct {
		Image       string            `json:"image,omitempty"`
		PullPolicy  string            `json:"pull_policy"`
		Environment map[string]string `json:"environment,omitempty"`
		Labels      map[string]string `json:"labels,omitempty"`
	}
	// JSON is YAML. Compose would take $ for a variable of its own.
	escape := func(s string) string { return strings.ReplaceAll(s, "$", "$$") }
	file := map[string]entry{}
	for _, s := range services {
		e := entry{Image: escape(s.Image), PullPolicy: "never"}
		if len(s.Env) > 0 {
			e.Environment = map[string]string{}
			for k, v := range s.Env {
				e.Environment[k] = escape(v)
			}
		}
		if s.Mark != "" {
			e.Labels = map[string]string{markLabel: escape(s.Mark)}
		}
		file[s.Name] = e
	}
	text, err := json.MarshalIndent(map[string]any{"services": file}, "", "  ")
	if err != nil {
		return nil, err
	}
	path, err := filepath.Abs(filepath.Join(c.Dir, "override.yaml"))
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(path, text, 0o600); err != nil {
		return nil, fmt.Errorf("write the replacements: %w", err)
	}
	// The first file is that of dc.sh.
	return []string{"-f", path}, nil
}

// Restart makes the services anew, the named ones only.
func (c *Compose) Restart(ctx context.Context, services []Service) error {
	args, err := c.override(services)
	if err != nil {
		return err
	}
	args = append(args, "up", "-d", "--no-deps", "--no-build", "--force-recreate", "--wait",
		"--wait-timeout", strconv.Itoa(int(readyWait/time.Second)))
	for _, s := range services {
		args = append(args, s.Name)
	}
	_, err = c.compose(ctx, "up", args...)
	return err
}

// RunOnce runs a container of the profile tools and removes it.
func (c *Compose) RunOnce(ctx context.Context, service Service, command []string) error {
	args, err := c.override([]Service{service})
	if err != nil {
		return err
	}
	args = append(args, "--profile", "tools", "run", "--rm", "-T", "--no-deps", service.Name)
	_, err = c.compose(ctx, "run "+service.Name, append(args, command...)...)
	return err
}

// Logs of one service.
func (c *Compose) Logs(ctx context.Context, service string, since time.Time) ([]byte, error) {
	return c.compose(ctx, "logs", "logs", "--no-color", "--no-log-prefix",
		"--since", since.UTC().Format(time.RFC3339), service)
}
