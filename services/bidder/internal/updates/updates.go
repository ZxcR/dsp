// Package updates is what the bidder knows about the campaigns from control: the
// snapshots and the messages of campaign.updates put together (TZ 6.2,
// "Применение в бидере", docs/decisions/020-bidder-updates.md). A pause and the
// kill switch act at once, everything else waits for the next build of the
// index. Nothing here is on the path of a bid request: it reads only the flags
// of the stops, the kill switch and the freshness, all atomic.
package updates

import (
	"cmp"
	"context"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/platform/kafka"
	"dsp-lab/platform/obs"
	"dsp-lab/services/bidder/internal/admission"
)

// maxAge bounds the age of a heartbeat, so that a nonsense at_ms does not
// overflow the arithmetic of the times.
const maxAge = 100 * 365 * 24 * time.Hour

// Metrics of the applying of updates. All are required.
type Metrics struct {
	SkippedVersion  prometheus.Counter // not newer than the known version
	SkippedSnapshot prometheus.Counter // already accounted for in the snapshot
	Unknown         prometheus.Counter // messages that cannot be understood
	PauseSeconds    prometheus.Observer
}

// Options of a State. All are required; Metrics may be given later, by
// Instrument.
type Options struct {
	Now   func() time.Time // technical time
	Fresh *admission.Freshness
	Kill  *atomic.Bool
	// Partitions of campaign.updates by the settings, for a snapshot without
	// offsets.
	Partitions int
	Errors     *obs.Throttle
	Metrics    Metrics
}

// entry is what is known of one campaign.
type entry struct {
	// known says that version is one. Without it the entry only keeps the flag
	// of an index that is still in use.
	known   bool
	version uint64
	// campaign is what the next index gets; nil: only the version is kept.
	campaign *dspv1.Campaign
	// stopped says that the known version is not active.
	stopped bool
	// stop is read by the requests. It is only ever set: a campaign that
	// resumes gets a new one, so that an index built before keeps refusing it.
	// nil until the campaign is in an index or stopped.
	stop *atomic.Bool
	// Where the latest message about the known version was; offset -1: none.
	partition int32
	offset    int64
}

func (e *entry) flag() *atomic.Bool {
	if e.stop == nil {
		e.stop = new(atomic.Bool)
	}
	return e.stop
}

// State is safe for concurrent use. Install, Open, Reset and Build are for the
// one goroutine that builds the index; Handle is for the reader of the topic.
type State struct {
	o Options

	mu      sync.Mutex
	entries map[uint32]*entry
	version uint64 // of the last snapshot
	// floor is, by partition, the offset below which the last snapshot already
	// has the messages.
	floor      map[int32]int64
	partitions []int32
	// marks are, by partition, the time the last heartbeat was sent, on the
	// clock of the bidder.
	marks  map[int32]time.Time
	synced bool // the topic has been read to its end since the start or Reset
	dirty  bool // there is something that the next index must have
	// received are the times of the edits that wait for an index.
	received   []time.Time
	duplicates int // campaigns listed twice in the last snapshot

	killKnown   bool
	killOn      bool
	killVersion uint64
}

// New makes an empty State.
func New(o Options) *State {
	return &State{o: o, entries: map[uint32]*entry{}, floor: map[int32]int64{}, marks: map[int32]time.Time{}}
}

// Instrument sets the Metrics of a State that was made without them, before its
// first Install or Handle: the gauges that read the State are registered
// together with these, so the State comes first.
func (s *State) Instrument(m Metrics) { s.o.Metrics = m }

// Install puts a snapshot under what the messages have told. A campaign keeps
// its known version if the snapshot has an older one; one that the snapshot
// does not have, and about which nothing came after its offsets, is stopped at
// once and leaves the next index. The snapshot must not change afterwards.
func (s *State) Install(snap *dspv1.Snapshot) {
	floor := map[int32]int64{}
	var partitions []int32
	for _, o := range snap.GetOffsets() {
		floor[o.GetPartition()] = o.GetNextOffset()
		partitions = append(partitions, o.GetPartition())
	}
	if len(partitions) == 0 {
		for p := range s.o.Partitions {
			partitions = append(partitions, int32(p))
		}
	}

	if len(partitions) == 0 {
		// Without them no heartbeat can tell that nothing is behind.
		s.o.Errors.Error("partitions of campaign.updates are not known: no offsets in the snapshot, " +
			"kafka.partitions is not set")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.version, s.floor, s.partitions, s.duplicates, s.dirty = snap.GetVersion(), floor, partitions, 0, true
	listed := make(map[uint32]struct{}, len(snap.GetCampaigns()))
	for _, c := range snap.GetCampaigns() {
		if _, ok := listed[c.GetId()]; ok {
			s.duplicates++
			continue
		}
		listed[c.GetId()] = struct{}{}
		e := s.entry(c.GetId())
		if e.known && (c.GetVersion() < e.version || c.GetVersion() == e.version && e.stopped) {
			continue
		}
		s.take(e, c)
	}
	for id, e := range s.entries {
		// Without a message since the offsets of the snapshot.
		if _, ok := listed[id]; !ok && (e.offset < 0 || e.offset < floor[e.partition]) {
			e.campaign = nil
			// Also in the index in use, which after a Reset is the only place
			// that still has it.
			if e.stop != nil {
				e.stop.Store(true)
			}
		}
	}
	if k := snap.GetKillSwitch(); k != nil {
		s.applyKill(k)
	}
	s.confirm()
}

func (s *State) entry(id uint32) *entry {
	e, ok := s.entries[id]
	if !ok {
		e = &entry{offset: -1}
		s.entries[id] = e
	}
	return e
}

// take makes c the known version of e. The stop acts before it returns.
func (s *State) take(e *entry, c *dspv1.Campaign) {
	e.known, e.version, e.campaign, e.stopped = true, c.GetVersion(), c, !c.GetActive()
	switch {
	case e.stopped:
		e.flag().Store(true)
	case e.stop != nil && e.stop.Load():
		e.stop = new(atomic.Bool)
	}
}

// Handle applies messages of one partition; it is a kafka.Handler and never
// fails: what cannot be understood is counted and passed by.
func (s *State) Handle(_ context.Context, batch []kafka.Message) error {
	received := s.o.Now()
	for i := range batch {
		s.apply(&batch[i], received)
	}
	return nil
}

func (s *State) apply(m *kafka.Message, received time.Time) {
	if len(m.Value) == 0 {
		return
	}
	// Parsed outside the lock: a pause must not wait for it.
	var u dspv1.CampaignUpdate
	if err := proto.Unmarshal(m.Value, &u); err != nil {
		s.unknown(m, "not a CampaignUpdate")
		return
	}
	switch v := u.GetUpdate().(type) {
	case *dspv1.CampaignUpdate_Upsert:
		if v.Upsert.GetId() == 0 {
			s.unknown(m, "a campaign without a number")
			return
		}
		s.upsert(v.Upsert, m.Partition, m.Offset, received)
	case *dspv1.CampaignUpdate_Heartbeat:
		s.heartbeat(m.Partition, v.Heartbeat.GetAtMs(), received)
	case *dspv1.CampaignUpdate_KillSwitch:
		s.mu.Lock()
		defer s.mu.Unlock()
		if !s.applyKill(v.KillSwitch) {
			s.o.Metrics.SkippedVersion.Inc()
		}
	case *dspv1.CampaignUpdate_Segment, *dspv1.CampaignUpdate_SegmentUpload, *dspv1.CampaignUpdate_DeleteCampaignId:
		// Not for the bidder. Campaigns are not deleted (docs/decisions/017, 4).
	default:
		s.unknown(m, "no known kind of update")
	}
}

// unknown counts a message and logs where it is, never what it holds (I9).
func (s *State) unknown(m *kafka.Message, why string) {
	s.o.Metrics.Unknown.Inc()
	s.o.Errors.Error("campaign update cannot be understood", "why", why,
		"partition", m.Partition, "offset", strconv.FormatInt(m.Offset, 10))
}

func (s *State) upsert(c *dspv1.Campaign, partition int32, offset int64, received time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.entry(c.GetId())
	newer := !e.known || c.GetVersion() > e.version
	if offset < s.floor[partition] {
		// The snapshot has it, also when the campaign is not there: it is
		// not brought back. Its version is remembered, and a stop, which can
		// revive nothing, acts.
		s.o.Metrics.SkippedSnapshot.Inc()
		switch {
		case !newer:
		case !c.GetActive():
			e.known, e.version, e.stopped = true, c.GetVersion(), true
			e.flag().Store(true)
		case e.campaign == nil:
			e.known, e.version, e.stopped = true, c.GetVersion(), false
		}
		return
	}
	if !newer {
		if c.GetVersion() == e.version {
			e.partition, e.offset = partition, offset
		}
		s.o.Metrics.SkippedVersion.Inc()
		return
	}
	e.partition, e.offset = partition, offset
	s.take(e, c)
	if e.stopped {
		s.o.Metrics.PauseSeconds.Observe(s.o.Now().Sub(received).Seconds())
		return
	}
	s.dirty = true
	s.received = append(s.received, received)
}

// applyKill takes a newer state of the kill switch and reports whether it was
// one. Until the topic is read to its end it is only turned on, never off.
func (s *State) applyKill(k *dspv1.KillSwitch) bool {
	if s.killKnown && k.GetVersion() <= s.killVersion {
		return false
	}
	s.killKnown, s.killOn, s.killVersion = true, k.GetOn(), k.GetVersion()
	if s.synced || s.killOn {
		s.o.Kill.Store(s.killOn)
	}
	return true
}

func (s *State) heartbeat(partition int32, atMS int64, received time.Time) {
	// The age by the time it was sent, not received: an old one read from the
	// topic is old. One from the future counts as sent now.
	age := min(max(received.Sub(time.UnixMilli(atMS)), 0), maxAge)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.marks[partition] = received.Add(-age)
	s.confirm()
}

// confirm tells the admission the age of the oldest of the partitions: campaigns
// are as fresh as the partition that is behind most. A partition without a
// heartbeat is not fresh. Before the topic is read to its end nothing is told.
func (s *State) confirm() {
	if !s.synced {
		return
	}
	var oldest time.Time
	for _, p := range s.partitions {
		mark, ok := s.marks[p]
		if !ok {
			s.o.Fresh.Forget()
			return
		}
		if oldest.IsZero() || mark.Before(oldest) {
			oldest = mark
		}
	}
	if oldest.IsZero() { // no partitions at all
		s.o.Fresh.Forget()
		return
	}
	s.o.Fresh.Confirm(oldest)
}

// Open says that the topic has been read to its end and the index built: from
// now on the heartbeats make the campaigns fresh and the kill switch follows.
func (s *State) Open() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.synced = true
	s.o.Kill.Store(s.killOn)
	s.confirm()
}

// Reset forgets everything that was applied, for a topic that was reset. It
// must not run beside Handle. The campaigns stop being fresh at once: until the
// new topic is read to its end no pause and no kill switch could be seen. The
// kill switch stays as it is, and the flags of the stops stay, so that a stop
// read anew still reaches the index in use.
func (s *State) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.entries {
		*e = entry{stop: e.stop, offset: -1}
	}
	s.version, s.floor, s.partitions, s.marks = 0, map[int32]int64{}, nil, map[int32]time.Time{}
	s.synced, s.dirty, s.received, s.duplicates = false, false, nil, 0
	s.killKnown, s.killOn, s.killVersion = false, false, 0
	s.o.Fresh.Forget()
}

// Build is what an index is made of.
type Build struct {
	Version   uint64            // of the last snapshot
	Campaigns []*dspv1.Campaign // the active ones, by number
	stops     map[uint32]*atomic.Bool
	// Received are the times of the edits that this build brings in.
	Received   []time.Time
	Duplicates int
}

// Stop is the flag of a campaign of the build: once set, it gets no more bids.
func (b *Build) Stop(id uint32) *atomic.Bool { return b.stops[id] }

// Build returns what the next index must hold, and ok false if nothing has
// changed since the last one.
func (s *State) Build() (b Build, ok bool) {
	s.mu.Lock()
	if !s.dirty {
		s.mu.Unlock()
		return b, false
	}
	b = Build{
		Version: s.version, Received: s.received, Duplicates: s.duplicates,
		Campaigns: make([]*dspv1.Campaign, 0, len(s.entries)),
		stops:     make(map[uint32]*atomic.Bool, len(s.entries)),
	}
	for id, e := range s.entries {
		if e.campaign != nil && !e.stopped {
			b.Campaigns = append(b.Campaigns, e.campaign)
			b.stops[id] = e.flag()
		}
	}
	s.dirty, s.received = false, nil
	s.mu.Unlock()
	slices.SortFunc(b.Campaigns, func(a, c *dspv1.Campaign) int { return cmp.Compare(a.GetId(), c.GetId()) })
	return b, true
}

// Counts returns the campaigns known to the bidder and how many of them are
// stopped.
func (s *State) Counts() (campaigns, stopped int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.entries {
		if e.campaign != nil {
			campaigns++
			if e.stopped {
				stopped++
			}
		}
	}
	return campaigns, stopped
}
