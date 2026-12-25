package exchange

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// maxRequest bounds the body of a start.
const maxRequest = 64 << 10

// Routes adds the control of the runs to mux (lab run is its client):
//
//	POST /run         start a run, the body is Request      202, 400, 409
//	GET  /run         Status                                200
//	POST /run/stop    stop the sending                      202, 404
//	GET  /run/result  Result of the run that has ended      200, 404, 409
//	GET  /truth/last-run             {"run": N}             200, 503
//	GET  /truth/totals?run_id=       truth.Totals           200, 400, 503
//
// An error is {"error": "..."}.
func (m *Manager) Routes(mux *http.ServeMux) {
	mux.HandleFunc("POST /run", func(w http.ResponseWriter, req *http.Request) {
		var body Request
		d := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxRequest))
		d.DisallowUnknownFields()
		if err := d.Decode(&body); err != nil {
			fail(w, http.StatusBadRequest, err)
			return
		}
		if _, err := d.Token(); !errors.Is(err, io.EOF) {
			fail(w, http.StatusBadRequest, errors.New("one JSON object is expected"))
			return
		}
		if err := m.Start(body); err != nil {
			fail(w, statusOf(err, http.StatusBadRequest), err)
			return
		}
		reply(w, http.StatusAccepted, m.Status())
	})
	mux.HandleFunc("GET /run", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, m.Status())
	})
	mux.HandleFunc("POST /run/stop", func(w http.ResponseWriter, _ *http.Request) {
		if err := m.Stop(); err != nil {
			fail(w, statusOf(err, http.StatusInternalServerError), err)
			return
		}
		reply(w, http.StatusAccepted, m.Status())
	})
	mux.HandleFunc("GET /truth/last-run", func(w http.ResponseWriter, req *http.Request) {
		ctx, cancel := context.WithTimeout(req.Context(), countLimit)
		defer cancel()
		n, err := m.cfg.Store.LastRun(ctx)
		if err != nil {
			fail(w, http.StatusServiceUnavailable, err)
			return
		}
		reply(w, http.StatusOK, map[string]uint64{"run": n})
	})
	mux.HandleFunc("GET /truth/totals", func(w http.ResponseWriter, req *http.Request) {
		runID := req.URL.Query().Get("run_id")
		if runID == "" {
			fail(w, http.StatusBadRequest, errors.New("want run_id"))
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), countLimit)
		defer cancel()
		totals, err := m.cfg.Store.Totals(ctx, runID)
		if err != nil {
			fail(w, http.StatusServiceUnavailable, err)
			return
		}
		reply(w, http.StatusOK, totals)
	})
	mux.HandleFunc("GET /run/result", func(w http.ResponseWriter, _ *http.Request) {
		res, err := m.Result()
		if err != nil {
			fail(w, statusOf(err, http.StatusInternalServerError), err)
			return
		}
		reply(w, http.StatusOK, res)
	})
}

func statusOf(err error, other int) int {
	switch {
	case errors.Is(err, ErrBusy):
		return http.StatusConflict
	case errors.Is(err, ErrNoRun):
		return http.StatusNotFound
	case errors.Is(err, ErrClosed):
		return http.StatusServiceUnavailable
	}
	return other
}

func fail(w http.ResponseWriter, status int, err error) {
	reply(w, status, map[string]string{"error": err.Error()})
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// The client has gone if this fails: nothing to do.
	_ = json.NewEncoder(w).Encode(body)
}
