package grpcobs

import (
	"context"
	"errors"
	"io"
	"maps"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"dsp-lab/platform/obs"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

const (
	checkMethod = "/grpc.health.v1.Health/Check"
	watchMethod = "/grpc.health.v1.Health/Watch"
)

// answering answers every call with err after delay.
type answering struct {
	healthpb.UnimplementedHealthServer
	err   error
	delay time.Duration
}

func (a *answering) Check(context.Context, *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	<-time.After(a.delay)
	return &healthpb.HealthCheckResponse{}, a.err
}

func (a *answering) Watch(*healthpb.HealthCheckRequest, grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error {
	<-time.After(a.delay)
	return a.err
}

func serve(t *testing.T, server *answering) (*grpc.ClientConn, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	metrics, err := NewServer(reg)
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer(grpc.ChainUnaryInterceptor(metrics.Unary), grpc.ChainStreamInterceptor(metrics.Stream))
	healthpb.RegisterHealthServer(s, server)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan error, 1)
	go func() { served <- s.Serve(listener) }()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		// Waits for the handlers, so that nothing is observed afterwards.
		s.GracefulStop()
		if err := <-served; err != nil {
			t.Error(err)
		}
	})
	return conn, reg
}

// gathered is what the registry says of the calls: their number by method and
// code, and the number and sum of the times by method.
func gathered(t *testing.T, reg *prometheus.Registry) (handled map[string]float64, times map[string]uint64, sums map[string]float64) {
	t.Helper()
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	handled, times, sums = map[string]float64{}, map[string]uint64{}, map[string]float64{}
	for _, f := range families {
		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			switch f.GetName() {
			case "grpc_server_handled_total":
				handled[labels["method"]+" "+labels["code"]] = m.GetCounter().GetValue()
			case "grpc_server_handling_seconds":
				h := m.GetHistogram()
				times[labels["method"]], sums[labels["method"]] = h.GetSampleCount(), h.GetSampleSum()
				var bounds []float64
				for _, b := range h.GetBucket() {
					bounds = append(bounds, b.GetUpperBound())
				}
				if !slices.Equal(bounds, obs.LatencyBuckets) {
					t.Errorf("bounds %v", bounds)
				}
			default:
				t.Errorf("unexpected %s", f.GetName())
			}
		}
	}
	return handled, times, sums
}

// call makes one call of each kind and returns what the client got.
func call(t *testing.T, conn *grpc.ClientConn) (unary, stream codes.Code) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	client := healthpb.NewHealthClient(conn)
	_, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
	unary = status.Code(err)
	watch, err := client.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = watch.Recv()
	if errors.Is(err, io.EOF) {
		err = nil
	}
	return unary, status.Code(err)
}

func TestCallsAreCountedAndTimed(t *testing.T) {
	const delay = 30 * time.Millisecond
	for name, c := range map[string]struct {
		err  error
		code codes.Code
	}{
		"success": {nil, codes.OK},
		"status":  {status.Error(codes.PermissionDenied, "no"), codes.PermissionDenied},
		// What is not a status is counted as the client sees it.
		"other error": {errors.New("broken"), codes.Unknown},
		"canceled":    {context.Canceled, codes.Canceled},
		"deadline":    {context.DeadlineExceeded, codes.DeadlineExceeded},
	} {
		t.Run(name, func(t *testing.T) {
			conn, reg := serve(t, &answering{err: c.err, delay: delay})
			unary, stream := call(t, conn)
			if unary != c.code || stream != c.code {
				t.Fatalf("the client got %v and %v, want %v", unary, stream, c.code)
			}
			handled, times, sums := gathered(t, reg)
			want := map[string]float64{checkMethod + " " + c.code.String(): 1, watchMethod + " " + c.code.String(): 1}
			if !maps.Equal(handled, want) {
				t.Errorf("handled %v, want %v", handled, want)
			}
			if !maps.Equal(times, map[string]uint64{checkMethod: 1, watchMethod: 1}) {
				t.Errorf("observations %v", times)
			}
			for method, sum := range sums {
				if sum < delay.Seconds() || sum > 10 {
					t.Errorf("%s took %v s", method, sum)
				}
			}
		})
	}
}

// A client chooses the name it calls: it must not choose a series.
func TestUnknownMethodsMakeNoSeries(t *testing.T) {
	conn, reg := serve(t, &answering{})
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	for _, method := range []string{"/grpc.health.v1.Health/Other", "/no.such.Service/Check", "/x"} {
		err := conn.Invoke(ctx, method, &healthpb.HealthCheckRequest{}, &healthpb.HealthCheckResponse{})
		if status.Code(err) != codes.Unimplemented {
			t.Errorf("%s: %v", method, err)
		}
	}
	if handled, times, _ := gathered(t, reg); len(handled) != 0 || len(times) != 0 {
		t.Errorf("handled %v, observations %v", handled, times)
	}
}

func TestSecondRegistrationFails(t *testing.T) {
	reg := prometheus.NewRegistry()
	if _, err := NewServer(reg); err != nil {
		t.Fatal(err)
	}
	if _, err := NewServer(reg); err == nil {
		t.Error("registered twice")
	}
}
