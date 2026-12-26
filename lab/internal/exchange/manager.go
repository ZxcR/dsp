package exchange

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Errors of the Manager.
var (
	ErrBusy   = errors.New("exchange: a run is going on")
	ErrNoRun  = errors.New("exchange: there was no run")
	ErrClosed = errors.New("exchange: closed")
)

// Manager holds the runs of the process, one at a time.
type Manager struct {
	cfg Config
	ctx context.Context

	mu     sync.Mutex
	run    *run // the last one
	cancel context.CancelFunc
	done   chan struct{}
	closed bool
}

// NewManager makes a manager whose runs stop when ctx ends.
func NewManager(ctx context.Context, cfg Config) *Manager { return &Manager{cfg: cfg, ctx: ctx} }

// Start checks the request and begins the run. A wrong request is an error
// that wraps nothing of the errors above.
func (m *Manager) Start(req Request) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	if m.busy() {
		return ErrBusy
	}
	p, err := m.cfg.check(req)
	if err != nil {
		return fmt.Errorf("start a run: %w", err)
	}
	ctx, cancel := context.WithCancel(m.ctx)
	r, done := &run{cfg: &m.cfg, plan: p, state: StatePreparing}, make(chan struct{})
	if c := p.settings.Scenario.Control; c != nil && c.Pause.Campaigns > 0 {
		r.bids = &bidLog{byCampaign: map[uint32][]BidAt{}}
	}
	m.run, m.cancel, m.done = r, cancel, done
	go func() {
		defer close(done)
		defer cancel()
		if tell := m.cfg.OnRun; tell != nil {
			tell(p.RunID)
			defer tell("")
		}
		r.execute(ctx)
	}()
	return nil
}

// busy is told under m.mu.
func (m *Manager) busy() bool {
	if m.done == nil {
		return false
	}
	select {
	case <-m.done:
		return false
	default:
		return true
	}
}

// Stop ends the sending of the run. The answers and rows still come in: Wait or
// the state tell when it is over.
func (m *Manager) Stop() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.run == nil {
		return ErrNoRun
	}
	m.cancel()
	return nil
}

// Wait returns when no run goes on, or when ctx ends.
func (m *Manager) Wait(ctx context.Context) error {
	m.mu.Lock()
	done := m.done
	m.mu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops the run, refuses new ones and waits for the goroutines.
func (m *Manager) Close() {
	m.mu.Lock()
	m.closed = true
	done := m.done
	if m.cancel != nil {
		m.cancel()
	}
	m.mu.Unlock()
	if done != nil {
		<-done
	}
}

// Status of the last run; state "idle" before the first one.
func (m *Manager) Status() Status {
	m.mu.Lock()
	r := m.run
	m.mu.Unlock()
	if r == nil {
		return Status{State: "idle"}
	}
	return r.status()
}

// Result of the last run, ErrBusy while it goes on.
func (m *Manager) Result() (*Result, error) {
	m.mu.Lock()
	r := m.run
	m.mu.Unlock()
	if r == nil {
		return nil, ErrNoRun
	}
	if res := r.result(); res != nil {
		return res, nil
	}
	return nil, ErrBusy
}
