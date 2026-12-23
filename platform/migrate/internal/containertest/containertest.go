// Package containertest starts a storage server in a throwaway container for the
// tests of the migration runners. The container has a memory limit and ends
// itself even if the test process is killed.
package containertest

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

// Spec describes the server.
type Spec struct {
	Name   string // part of the container name: dsp-lab-test-<Name>-xxxxxxxx
	Image  string
	Memory string
	Port   string   // the port inside, published on 127.0.0.1
	Args   []string // further arguments of docker run: -e, -v
	// Command is the entrypoint of the image and its arguments.
	Command []string
	// Ready are parts of log lines, seen in this order once the server is up.
	Ready []string
}

const lifeSeconds = "300"

// Start runs the container and waits until the server is up. remove is never
// nil and must be called even after an error.
func Start(ctx context.Context, s Spec) (addr string, remove func() error, err error) {
	name := "dsp-lab-test-" + s.Name + "-" + strings.ToLower(rand.Text()[:8])
	remove = func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		out, err := exec.CommandContext(ctx, "docker", "rm", "-f", "-v", name).CombinedOutput()
		if err != nil && !strings.Contains(string(out), "No such container") {
			return fmt.Errorf("remove %s: %w: %s", name, err, out)
		}
		return nil
	}
	args := []string{"run", "-d", "--rm", "--init", "--name", name, "--memory", s.Memory,
		"-p", "127.0.0.1::" + s.Port}
	args = append(args, s.Args...)
	args = append(args, "--entrypoint", "timeout", s.Image, "-s", "KILL", lifeSeconds)
	args = append(args, s.Command...)
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		return "", remove, fmt.Errorf("docker run: %w: %s", err, out)
	}
	if err := waitLog(ctx, name, s.Ready); err != nil {
		return "", remove, err
	}
	out, err := exec.CommandContext(ctx, "docker", "port", name, s.Port+"/tcp").Output()
	if err != nil {
		return "", remove, fmt.Errorf("docker port: %w", err)
	}
	addr, _, _ = strings.Cut(strings.TrimSpace(string(out)), "\n")
	return addr, remove, nil
}

// waitLog follows the container log until every part of ready has appeared.
func waitLog(ctx context.Context, name string, ready []string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "logs", "-f", name)
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		return err
	}
	defer func() {
		cancel()
		_ = cmd.Wait()
	}()
	var tail []string
	lines := bufio.NewScanner(out)
	lines.Buffer(make([]byte, 1<<20), 1<<20)
	for lines.Scan() {
		if len(ready) > 0 && strings.Contains(lines.Text(), ready[0]) {
			ready = ready[1:]
		}
		if len(ready) == 0 {
			return nil
		}
		tail = append(tail, lines.Text())
		tail = tail[max(0, len(tail)-20):]
	}
	return errors.New("the server did not start:\n" + strings.Join(tail, "\n"))
}
