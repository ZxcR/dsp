package controlapi_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/lab/internal/controlapi"
	"dsp-lab/lab/internal/controltest"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// memory serves requests without a network, so the fake clock of synctest runs.
type memory struct{ handler http.Handler }

func (m memory) RoundTrip(req *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	m.handler.ServeHTTP(w, req)
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	return w.Result(), nil
}

func client(fake http.Handler, key string) *controlapi.Client {
	return controlapi.New([]string{controlapi.KeySetting + "=" + key}, memory{fake})
}

func campaigns(n int) []*dspv1.Campaign {
	out := make([]*dspv1.Campaign, n)
	for i := range out {
		out[i] = &dspv1.Campaign{Id: uint32(i + 1), AdvertiserId: 1, Active: true, MaxBidMicros: 1000}
	}
	return out
}

// The import goes over a real gRPC connection.
func TestImport(t *testing.T) {
	for name, breakAfter := range map[string]int{"whole": 0, "broken off": 30} {
		t.Run(name, func(t *testing.T) {
			fake := controltest.New(time.Now)
			fake.BreakImportAfter = breakAfter
			l, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer fake.Serve(l)()
			got, err := controlapi.GRPC(l.Addr().String(), controltest.Key)(t.Context(), campaigns(100))
			stored, _ := fake.Count()
			if breakAfter == 0 {
				if err != nil || got.GetImported() != 100 || got.GetLastUpdateId() != 100 || stored != 100 {
					t.Fatal(got, err, stored)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "broke off") ||
				!strings.Contains(err.Error(), "campaign refused by the test") || stored != 30 {
				t.Fatal(got, err, stored)
			}
		})
	}
}

func TestImportWithoutControl(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := l.Addr().String()
	_ = l.Close()
	_, err = controlapi.GRPC(address, controltest.Key)(t.Context(), campaigns(1))
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "the key was not refused") {
		t.Fatal(err)
	}
}

// A refusal of the key is told at once, without the key, and nothing is written.
func TestImportRefused(t *testing.T) {
	const wrong = "a-wrong-key-that-must-not-be-printed-012345"
	fake := controltest.New(time.Now)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Serve(l)()
	// Far more than the window of a stream: Send fails while the list is sent.
	list := campaigns(100_000)
	for key, code := range map[string]codes.Code{
		wrong: codes.Unauthenticated, "": codes.Unauthenticated, controltest.ClientKey: codes.PermissionDenied,
	} {
		_, err := controlapi.GRPC(l.Addr().String(), key)(t.Context(), list)
		if err == nil || !strings.Contains(err.Error(), "is refused ("+code.String()+")") ||
			!strings.Contains(err.Error(), "CONTROL_ADMIN_KEY") || !strings.Contains(err.Error(), "restarted") ||
			strings.Contains(err.Error(), "batches") {
			t.Error(code, err)
		}
		if key != "" && err != nil && strings.Contains(err.Error(), key) {
			t.Error("the key is told:", code)
		}
	}
	if stored, imports := fake.Count(); stored != 0 || imports != 0 {
		t.Error(stored, imports)
	}
}

// echo answers an import with a status that quotes what it was sent.
type echo struct {
	dspv1.UnimplementedControlAdminServer
	code  codes.Code
	calls atomic.Int32
}

func (e *echo) ImportCampaigns(stream grpc.ClientStreamingServer[dspv1.Campaign, dspv1.ImportSummary]) error {
	e.calls.Add(1)
	md, _ := metadata.FromIncomingContext(stream.Context())
	return status.Errorf(e.code, "got %d values: %q", len(md.Get("authorization")), md.Get("authorization"))
}

// The metadata holds one value of the key, one call is made, and no error tells
// the key even if control quotes it.
func TestImportDoesNotQuoteTheKey(t *testing.T) {
	const key = "a-key-that-control-quotes-back-0123456789"
	for _, code := range []codes.Code{
		codes.Unauthenticated, codes.PermissionDenied, codes.Unavailable, codes.Internal,
	} {
		server, fake := grpc.NewServer(), &echo{code: code}
		dspv1.RegisterControlAdminServer(server, fake)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = server.Serve(l)
		}()
		// A value of the caller does not join the key.
		ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer other")
		_, err = controlapi.GRPC(l.Addr().String(), key)(ctx, campaigns(3))
		server.Stop()
		<-done
		if err == nil || strings.Contains(err.Error(), key) || fake.calls.Load() != 1 {
			t.Error(code, err, fake.calls.Load())
			continue
		}
		refused := code == codes.Unauthenticated || code == codes.PermissionDenied
		if refused != strings.Contains(err.Error(), "is refused") {
			t.Error(code, err)
		}
		if !refused && !strings.Contains(err.Error(), `got 1 values: ["Bearer ***"]`) {
			t.Error(code, err)
		}
	}
}

func TestWaitPublished(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		published func(since time.Duration, last uint64) (uint64, bool)
		took      time.Duration // 0: an error is expected
		want      string
	}{
		"silent for 4 s, then behind": {func(since time.Duration, last uint64) (uint64, bool) {
			switch {
			case since < 4*time.Second:
				return 0, false
			case since < 6*time.Second:
				return last - 1, true
			}
			return last, true
		}, 6 * time.Second, ""},
		"never there": {func(time.Duration, uint64) (uint64, bool) { return 0, false }, 0, "shows no"},
		"one behind":  {func(_ time.Duration, last uint64) (uint64, bool) { return last - 1, true }, 0, "is 9"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				fake, began := controltest.New(time.Now), time.Now()
				fake.Published = func(last uint64) (uint64, bool) { return tc.published(time.Since(began), last) }
				if _, err := fake.Import(t.Context(), campaigns(10)); err != nil {
					t.Fatal(err)
				}
				err := client(fake, controltest.Key).WaitPublished(t.Context(), 10)
				took := time.Since(began)
				if tc.took > 0 {
					if err != nil || took < tc.took || took > tc.took+time.Second {
						t.Error(took, err)
					}
				} else if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Error(took, err)
				}
			})
		})
	}
}

func TestInterruptedWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := controltest.New(time.Now)
		fake.Published = func(uint64) (uint64, bool) { return 0, true }
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := client(fake, controltest.Key).WaitPublished(ctx, 5); err == nil {
			t.Error("no error")
		}
	})
}

func TestAPI(t *testing.T) {
	fake := controltest.New(time.Now)
	fake.PageSize = 3
	if _, err := fake.Import(t.Context(), campaigns(7)); err != nil {
		t.Fatal(err)
	}
	c := client(fake, controltest.Key)
	var all []controlapi.Campaign
	for cursor := ""; ; {
		items, next, err := c.List(t.Context(), "active", cursor)
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, items...)
		if cursor = next; next == "" {
			break
		}
	}
	if len(all) != 7 || all[6].ID != 7 || all[6].Version != 1 {
		t.Fatal(all)
	}
	got, err := c.SetMaxBid(t.Context(), 2, 1, 1005)
	if err != nil || got.Version != 2 {
		t.Fatal(got, err)
	}
	if _, err := c.SetMaxBid(t.Context(), 2, 1, 1006); controlapi.Status(err) != http.StatusPreconditionFailed {
		t.Error("an old version:", err)
	}
	if got, err := c.Pause(t.Context(), 2, 2); err != nil || got.Status != "paused" || got.Version != 3 {
		t.Error(got, err)
	}
	if _, err := c.Campaign(t.Context(), 100); controlapi.Status(err) != http.StatusNotFound {
		t.Error(err)
	}
	fake.Fail = func(string, string) int { return http.StatusServiceUnavailable }
	if _, err := c.Pause(t.Context(), 3, 1); controlapi.Status(err) != http.StatusServiceUnavailable {
		t.Error(err)
	}
}

// The key is named neither by an error nor by what control answers with it.
func TestWrongKey(t *testing.T) {
	const key = "a-wrong-key-that-must-not-be-printed-012345"
	_, err := client(controltest.New(time.Now), key).Campaign(t.Context(), 1)
	if controlapi.Status(err) != http.StatusUnauthorized || !strings.Contains(err.Error(), controlapi.KeySetting) ||
		strings.Contains(err.Error(), key) {
		t.Error(err)
	}
	echo := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"detail":"got ` + req.Header.Get("Authorization") + `"}`))
	})
	if _, err := client(echo, key).Campaign(t.Context(), 1); err == nil || strings.Contains(err.Error(), key) {
		t.Error(err)
	}
	if err := client(echo, "").Ready(); err == nil {
		t.Error("no key passes")
	}
	if err := client(echo, "line\nbreak").Ready(); err == nil || strings.Contains(err.Error(), "break\n") {
		t.Error(err)
	}
}

func TestRedirectDoesNotCarryTheKey(t *testing.T) {
	followed := false
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed = true }))
	defer other.Close()
	first := httptest.NewServer(http.RedirectHandler(other.URL, http.StatusFound))
	defer first.Close()
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	c := controlapi.New([]string{controlapi.KeySetting + "=" + controltest.Key, controlapi.URLSetting + "=" + first.URL},
		transport)
	if _, err := c.Campaign(t.Context(), 1); controlapi.Status(err) != http.StatusFound || followed {
		t.Error(err, followed)
	}
}
