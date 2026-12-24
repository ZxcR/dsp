//go:build linux && (amd64 || arm64)

package admission

import (
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// step is the step of the kernel clock with a margin: tcpi_last_data_recv is a
// count of ticks, 4 ms with CONFIG_HZ=250 and 10 ms with the slowest one.
const step = 10 * time.Millisecond

// pair is a real connection: the client and what the server sees of it.
func pair(t *testing.T) (client, server net.Conn, ctx context.Context) {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	client, err = (&net.Dialer{}).DialContext(context.Background(), "tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server, err = l.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = client.Close(), server.Close() })
	return client, server, ConnContext(context.Background(), server)
}

// pause waits for time to pass: there is no event to wait for when what is
// measured is the time itself.
func pause(d time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	<-ctx.Done()
}

func send(t *testing.T, client, server net.Conn, data string) {
	t.Helper()
	if _, err := io.WriteString(client, data); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(server, make([]byte, len(data))); err != nil {
		t.Fatal(err)
	}
}

func waited(t *testing.T, ctx context.Context) time.Duration {
	t.Helper()
	d, ok := Waited(ctx)
	if !ok {
		t.Fatal("the wait cannot be told")
	}
	return d
}

// The wait is counted from the data of the latest request of a connection, not
// from the earlier ones and not from the reading of it.
func TestWaitedOnOneConnection(t *testing.T) {
	client, server, ctx := pair(t)
	const idle = 100 * time.Millisecond

	send(t, client, server, "first")
	pause(idle) // read long ago: the age of the data grows all the same
	if d := waited(t, ctx); d < idle-step {
		t.Fatal("first request waited", d)
	}

	before := time.Now()
	send(t, client, server, "second")
	d := waited(t, ctx)
	// However slow the machine, the data is not older than its sending.
	if limit := time.Since(before) + step; d > limit {
		t.Fatalf("second request: %v, sent no more than %v ago: counted from the old data", d, limit)
	}
}

// What is measured is the age of the last segment: a body that comes after the
// headers, or a next request of a client that pipelines, makes the data look
// younger than the first byte of the request.
func TestWaitedIsOfTheLastData(t *testing.T) {
	client, server, ctx := pair(t)
	const gap = 100 * time.Millisecond

	start := time.Now()
	send(t, client, server, "headers")
	pause(gap)
	before := time.Now()
	send(t, client, server, "body")
	d := waited(t, ctx)
	if d > time.Since(before)+step || time.Since(start) < gap {
		t.Fatal("want the age of the body, got", d)
	}
}

func TestWaitedUnknown(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _, _ = a.Close(), b.Close() }()
	for name, ctx := range map[string]context.Context{
		"no connection": context.Background(),
		"not a socket":  ConnContext(context.Background(), a),
	} {
		if d, ok := Waited(ctx); ok || d != 0 {
			t.Error(name, d, ok)
		}
	}
	// A closed connection: the call fails.
	client, server, ctx := pair(t)
	_, _ = client.Close(), server.Close()
	if d, ok := Waited(ctx); ok || d != 0 {
		t.Error("closed", d, ok)
	}
}

func TestWaitedDoesNotAllocate(t *testing.T) {
	_, _, ctx := pair(t)
	if n := testing.AllocsPerRun(100, func() { Waited(ctx) }); n != 0 {
		t.Fatal("allocations:", n)
	}
}
