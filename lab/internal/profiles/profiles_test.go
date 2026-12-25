package profiles

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// pyroscopeFake keeps what was asked of it.
type pyroscopeFake struct {
	mu     sync.Mutex
	got    []string // query and body
	status int
}

func (f *pyroscopeFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.got = append(f.got, r.URL.String()+" "+string(body))
	w.WriteHeader(f.status)
}

// holds tells whether an upload names all the parts.
func (f *pyroscopeFake) holds(parts ...string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
next:
	for _, upload := range f.got {
		for _, part := range parts {
			if !strings.Contains(upload, part) {
				continue next
			}
		}
		return true
	}
	return false
}

// patient waits for the last uploads as long as they take.
func patient(t *testing.T) {
	old := stopGrace
	stopGrace = time.Hour
	t.Cleanup(func() { stopGrace = old })
}

// The label run_id is that of the run that goes on, without a restart of the
// process.
func TestRunLabelFollowsTheRuns(t *testing.T) {
	patient(t)
	fake := &pyroscopeFake{status: http.StatusOK}
	server := httptest.NewServer(fake)
	defer server.Close()
	// Each change is seen as sent before the next one, so that none is skipped.
	for _, id := range []string{"7", "8"} {
		s := Start(server.URL, "v1", "", slog.New(slog.DiscardHandler), time.Now)
		s.Run(id)
		s.Close()
		if !fake.holds("run_id%3D"+id, "service%3Dlab") && !fake.holds("run_id="+id, "service=lab") {
			t.Fatal("no profile of the run", id, fake.got)
		}
	}
}

func TestNoAddress(t *testing.T) {
	s := Start("", "v1", "7", slog.New(slog.DiscardHandler), time.Now)
	s.Run("8")
	s.Close()
	if s != nil {
		t.Error("a sender without an address")
	}
}

// A Pyroscope that fails is told once a second at most, without the address.
func TestFailureIsLoggedRarely(t *testing.T) {
	patient(t)
	fake := &pyroscopeFake{status: http.StatusInternalServerError}
	server := httptest.NewServer(fake)
	defer server.Close()
	var out bytes.Buffer
	at := time.Unix(100, 0)
	url := strings.Replace(server.URL, "http://", "http://user:hunter2@", 1)
	s := Start(url, "v1", "7", slog.New(slog.NewTextHandler(&out, nil)), func() time.Time { return at })
	s.Run("8")
	s.Close()
	text := out.String()
	if strings.Count(text, "sending profiles failed") != 1 || !strings.Contains(text, "500") ||
		strings.Contains(text, "hunter2") || strings.Contains(text, "127.0.0.1") {
		t.Error(text)
	}
}

var sink []byte

// garbageOfRunSeven allocates what only the heap profile of run 7 may hold.
//
//go:noinline
func garbageOfRunSeven() {
	for range 16 {
		sink = make([]byte, 4<<20) // far above the sampling rate of the profile
	}
	sink = nil
}

// heapsWith counts the heap profiles of a run, and those that name the function.
func (f *pyroscopeFake) heapsWith(t *testing.T, runID, function string) (all, naming int) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, upload := range f.got {
		address, body, _ := strings.Cut(upload, " ")
		if !strings.Contains(address, "run_id%3D"+runID) && !strings.Contains(address, "run_id="+runID) {
			continue
		}
		// The body is a form: its profile is a gzipped pprof.
		boundary, _, _ := strings.Cut(strings.TrimPrefix(body, "--"), "\r\n")
		form := multipart.NewReader(strings.NewReader(body), boundary)
		var profile []byte
		heap := false
		for {
			part, err := form.NextPart()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			data, err := io.ReadAll(part)
			if err != nil {
				t.Fatal(err)
			}
			switch part.FormName() {
			case "profile":
				profile = data
			case "sample_type_config":
				heap = bytes.Contains(data, []byte("alloc_space"))
			}
		}
		if !heap {
			continue
		}
		unzipped, err := gzip.NewReader(bytes.NewReader(profile))
		if err != nil {
			t.Fatal(err)
		}
		text, err := io.ReadAll(unzipped)
		if err != nil {
			t.Fatal(err)
		}
		all++
		if bytes.Contains(text, []byte(function)) {
			naming++
		}
	}
	return all, naming
}

// What one run allocated is not in the heap profile of the next one.
func TestHeapProfileHoldsItsRunOnly(t *testing.T) {
	patient(t)
	fake := &pyroscopeFake{status: http.StatusOK}
	server := httptest.NewServer(fake)
	defer server.Close()
	s := &Sender{url: server.URL, version: "v1", log: slog.New(slog.DiscardHandler), now: time.Now}
	stop := s.profile("7")
	garbageOfRunSeven()
	stop()
	stop = s.profile("8")
	runtime.GC()
	stop()
	if all, naming := fake.heapsWith(t, "7", "garbageOfRunSeven"); all == 0 || naming == 0 {
		t.Fatal("the run that allocated does not show it:", all, naming)
	}
	if all, naming := fake.heapsWith(t, "8", "garbageOfRunSeven"); all == 0 || naming != 0 {
		t.Error("run 8 holds what run 7 allocated:", naming, "of", all)
	}
}
