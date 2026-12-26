package service

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"dsp-lab/platform/obs"
	"dsp-lab/platform/obs/grpcobs"
	"dsp-lab/services/control/internal/db"
	"dsp-lab/services/control/internal/keys"
)

// checkTimeout bounds the search for the key of a call.
const checkTimeout = 5 * time.Second

// access decides whether a call may go on: nil or the status that refuses it.
type access func(ctx context.Context) error

// adminOnly lets in the calls that carry a key of the administrator in the
// metadata "authorization: Bearer <key>", as the API does in its header
// (docs/decisions/019). Until ready, none: the key of an earlier start may
// still be in the database. No text of it holds a key.
func adminOnly(pool *pgxpool.Pool, ready func() bool, errs *obs.Throttle) access {
	unauthenticated := status.Error(codes.Unauthenticated, "a valid access key is needed")
	return func(ctx context.Context) error {
		if !ready() {
			return status.Error(codes.Unavailable, "the service is starting")
		}
		values := metadata.ValueFromIncomingContext(ctx, "authorization")
		if len(values) != 1 {
			return unauthenticated
		}
		key, ok := keys.Bearer(values[0])
		if !ok {
			return unauthenticated
		}
		findCtx, cancel := context.WithTimeout(ctx, checkTimeout)
		defer cancel()
		who, err := keys.Find(findCtx, pool, key)
		switch {
		case errors.Is(err, keys.ErrUnknown):
			return unauthenticated
		case err != nil && ctx.Err() != nil: // the caller has gone
			return status.FromContextError(ctx.Err()).Err()
		case err != nil:
			errs.Error("cannot check the key of a grpc call", "cause", db.Cause(err))
			if db.Unavailable(err) {
				return status.Error(codes.Unavailable, "the database is unavailable")
			}
			return status.Error(codes.Internal, "cannot check the key")
		case who.Role != keys.Admin:
			return status.Error(codes.PermissionDenied, "only the administrator may do this")
		}
		return nil
	}
}

// newGRPC is a server every call of which, unary or streaming, passes may
// before it reaches its handler, so no method added later is left open. A panic
// on the way or in the handler fails its call only.
func newGRPC(may access, errs *obs.Throttle, measured *grpcobs.Server) *grpc.Server {
	return grpc.NewServer(
		// Stop returns only after the handlers: none of them outlives the pool.
		grpc.WaitForHandlers(true),
		// First in both chains: a refused and a panicked call are counted too.
		grpc.ChainUnaryInterceptor(measured.Unary), grpc.ChainStreamInterceptor(measured.Stream),
		grpc.ChainUnaryInterceptor(
			func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
				defer recovered(errs, &err)
				if err := may(ctx); err != nil {
					return nil, err
				}
				return handler(ctx, req)
			}),
		grpc.ChainStreamInterceptor(
			func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
				defer recovered(errs, &err)
				if err := may(stream.Context()); err != nil {
					return err
				}
				return handler(srv, stream)
			}),
	)
}
