// Package grpcobs counts and times the calls a gRPC server takes (TZ 8). It is
// apart from obs so that a program without gRPC does not link it.
package grpcobs

import (
	"context"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"dsp-lab/platform/obs"
)

// Server holds the metrics of the gRPC server of a program. Its interceptors go
// first in the chain, so that they see what the later ones answer: refusals and
// recovered panics.
//
// The label method is the full name of a registered method: gRPC answers an
// unknown one without the interceptors. A server with
// grpc.UnknownServiceHandler must not use them, as they would take whatever
// name a client sends.
type Server struct {
	handled *prometheus.CounterVec
	seconds *prometheus.HistogramVec
}

// NewServer registers the metrics. It is for one call per registry.
func NewServer(reg prometheus.Registerer) (*Server, error) {
	s := &Server{
		handled: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "grpc_server_handled_total",
			Help: "Calls of gRPC the server has answered, by method and code.",
		}, []string{"method", "code"}),
		seconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "grpc_server_handling_seconds",
			Help:    "Time from a call of gRPC to the end of its handler, a whole stream for a streaming one.",
			Buckets: obs.LatencyBuckets,
		}, []string{"method"}),
	}
	for _, c := range []prometheus.Collector{s.handled, s.seconds} {
		if err := reg.Register(c); err != nil {
			return nil, fmt.Errorf("grpcobs: register metrics: %w", err)
		}
	}
	return s, nil
}

// Unary measures a unary call.
func (s *Server) Unary(ctx context.Context, req any, info *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	resp, err := handler(ctx, req)
	s.observe(info.FullMethod, start, err)
	return resp, err
}

// Stream measures a streaming call.
func (s *Server) Stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo,
	handler grpc.StreamHandler) error {
	start := time.Now()
	err := handler(srv, stream)
	s.observe(info.FullMethod, start, err)
	return err
}

func (s *Server) observe(method string, start time.Time, err error) {
	// The code the client gets: grpc turns an error that is not a status in
	// the same way.
	answer, ok := status.FromError(err)
	if !ok {
		answer = status.FromContextError(err)
	}
	s.handled.WithLabelValues(method, answer.Code().String()).Inc()
	s.seconds.WithLabelValues(method).Observe(time.Since(start).Seconds())
}
