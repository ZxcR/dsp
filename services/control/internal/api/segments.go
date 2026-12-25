package api

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	dspv1 "dsp-lab/gen/dsp/v1"
	"dsp-lab/services/control/internal/catalog"
	"dsp-lab/services/control/internal/journal"
)

const (
	// uploadStall is how long a client may send nothing of a list.
	uploadStall = 30 * time.Second
	// maxLine is a user with a few thousand segments, far above
	// profile.max_segments.
	maxLine = 64 << 10

	defaultTTLDays = 90 // the default of the table
	maxTTLDays     = 365
)

// Segment is a set of users.
type Segment struct {
	ID           int32  `json:"id"`
	AdvertiserID int32  `json:"advertiser_id"`
	Name         string `json:"name"`
	Source       string `json:"source"`
	TTLDays      int32  `json:"ttl_days"`
}

type segmentRequest struct {
	AdvertiserID int32  `json:"advertiser_id"`
	Name         string `json:"name"`
	Source       string `json:"source"`   // pixel or upload
	TTLDays      *int32 `json:"ttl_days"` // absent: 90
}

// Upload is a list of users that was taken.
type Upload struct {
	ID        int64  `json:"id"`
	SegmentID int32  `json:"segment_id"` // 0: each line has its own segments
	Path      string `json:"path"`
}

func (a *api) createSegment(c *call) error {
	var req segmentRequest
	if err := a.read(c, &req); err != nil {
		return err
	}
	seg := Segment{AdvertiserID: req.AdvertiserID, Name: req.Name, Source: req.Source, TTLDays: defaultTTLDays}
	if req.TTLDays != nil {
		seg.TTLDays = *req.TTLDays
	}
	err := a.tx(c, func(tx pgx.Tx) error {
		if err := c.ownAdvertiser(tx, seg.AdvertiserID); err != nil {
			return err
		}
		if err := catalog.CheckName("name", seg.Name); err != nil {
			return asProblem(err)
		}
		if seg.Source != "pixel" && seg.Source != "upload" {
			return unprocessable("source: want pixel or upload")
		}
		if seg.TTLDays < 1 || seg.TTLDays > maxTTLDays {
			return unprocessable("ttl_days: want from 1 to 365")
		}
		err := tx.QueryRow(c.ctx,
			"INSERT INTO segment (advertiser_id, name, source, ttl_days) VALUES ($1, $2, $3, $4) RETURNING id",
			seg.AdvertiserID, seg.Name, seg.Source, seg.TTLDays).Scan(&seg.ID)
		var pg *pgconn.PgError
		if errors.As(err, &pg) && pg.Code == "23505" {
			return conflict("the advertiser has a segment with this name")
		}
		if err != nil {
			return err
		}
		after, err := json.Marshal(&seg)
		if err != nil {
			return err
		}
		if err := journal.Audit(c.ctx, tx, journal.Entry{
			KeyID: &c.who.KeyID, Action: "create", Entity: "segment", EntityID: int64(seg.ID), After: after,
		}); err != nil {
			return err
		}
		// A segment is never changed, so its version stays 1.
		return journal.Segment(c.ctx, tx, &dspv1.Segment{
			Id: uint32(seg.ID), AdvertiserId: uint32(seg.AdvertiserID), TtlDays: uint32(seg.TTLDays), Version: 1,
		})
	})
	if err != nil {
		return err
	}
	return a.answer(c, seg)
}

func (a *api) uploadOne(c *call) error {
	id, err := c.id()
	if err != nil {
		return err
	}
	var owner int32
	err = a.Pool.QueryRow(c.ctx, "SELECT advertiser_id FROM segment WHERE id = $1", id).Scan(&owner)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !c.who.Owns(owner)) {
		return notFound
	}
	if err != nil {
		return err
	}
	return a.upload(c, id)
}

func (a *api) uploadMany(c *call) error { return a.upload(c, 0) }

// upload streams the body into uploads/segments/ and then records it: the
// record never names a file that is not there. A file whose record failed stays
// behind, unnamed.
func (a *api) upload(c *call, segment int32) error {
	if a.Files == nil {
		return &Problem{Status: http.StatusServiceUnavailable, Detail: "the file storage is not set"}
	}
	up := Upload{SegmentID: segment}
	// The number is taken first: the file is named after it.
	err := a.Pool.QueryRow(c.ctx, "SELECT nextval(pg_get_serial_sequence('segment_upload', 'id'))").Scan(&up.ID)
	if err != nil {
		return err
	}
	up.Path = "uploads/segments/" + strconv.FormatInt(up.ID, 10) + ".txt"

	body := &deadlineReader{
		r:       http.MaxBytesReader(c.w, c.r.Body, a.MaxUploadBytes),
		control: http.NewResponseController(c.w), now: a.Now,
	}
	list := &listReader{r: body, own: segment == 0}
	// Not c.ctx: a long list is not cut by the deadline of the queries.
	err = a.Files.Put(c.r.Context(), up.Path, list)
	_ = body.control.SetReadDeadline(time.Time{})
	var tooLarge *http.MaxBytesError
	var wrong *lineError
	switch {
	case errors.As(err, &tooLarge):
		return &Problem{Status: http.StatusRequestEntityTooLarge, Detail: "the list is too large"}
	case errors.As(err, &wrong):
		return unprocessable(wrong.Error())
	case body.err != nil: // the client, not the storage
		return badRequest("cannot read the body")
	case err != nil:
		return err
	}

	// The queries get a new deadline: the one of c has run while the body came.
	ctx, cancel := context.WithTimeout(c.r.Context(), dbTimeout)
	defer cancel()
	c.ctx = ctx
	err = a.tx(c, func(tx pgx.Tx) error {
		var seg *int32
		if segment != 0 {
			seg = &segment
		}
		if _, err := tx.Exec(c.ctx, `INSERT INTO segment_upload (id, segment_id, path)
OVERRIDING SYSTEM VALUE VALUES ($1, $2, $3)`, up.ID, seg, up.Path); err != nil {
			return err
		}
		after, err := json.Marshal(&up)
		if err != nil {
			return err
		}
		if err := journal.Audit(c.ctx, tx, journal.Entry{
			KeyID: &c.who.KeyID, Action: "upload", Entity: "segment_upload", EntityID: up.ID, After: after,
		}); err != nil {
			return err
		}
		return journal.SegmentUpload(c.ctx, tx,
			&dspv1.SegmentUpload{Id: uint64(up.ID), SegmentId: uint32(segment), Path: up.Path})
	})
	if err != nil {
		return err
	}
	return a.answer(c, up)
}

// deadlineReader lets a long body through and stops one that stalls.
type deadlineReader struct {
	r       io.Reader
	control *http.ResponseController
	now     func() time.Time
	err     error // of the source
}

func (d *deadlineReader) Read(p []byte) (int, error) {
	_ = d.control.SetReadDeadline(d.now().Add(uploadStall)) // not for a test recorder
	n, err := d.r.Read(p)
	if err != nil && err != io.EOF {
		d.err = err
	}
	return n, err
}

// lineError is a line of a list that profiler could not read.
type lineError struct {
	line   int // from 1; 0: the list is empty
	reason string
}

func (e *lineError) Error() string {
	if e.line == 0 {
		return e.reason
	}
	return "line " + strconv.Itoa(e.line) + ": " + e.reason
}

// listReader passes a list of users through and fails on its first wrong line
// (TZ 6.6): 32 hex digits of a user, then, with own, the numbers of its
// segments, each after a comma. Lines end with "\n", the last one may not.
type listReader struct {
	r     io.Reader
	own   bool
	line  []byte // the unfinished one
	lines int
	err   error
}

func (l *listReader) Read(p []byte) (int, error) {
	if l.err != nil {
		return 0, l.err
	}
	n, err := l.r.Read(p)
	for rest := p[:n]; l.err == nil && len(rest) > 0; {
		end := bytes.IndexByte(rest, '\n')
		part := rest
		if end >= 0 {
			part = rest[:end]
		}
		if len(l.line)+len(part) > maxLine {
			l.err = &lineError{l.lines + 1, "too long"}
			break
		}
		l.line = append(l.line, part...)
		if end < 0 {
			break
		}
		l.check()
		rest = rest[end+1:]
	}
	if l.err == nil && err == io.EOF {
		if len(l.line) > 0 {
			l.check()
		}
		if l.err == nil && l.lines == 0 {
			l.err = &lineError{0, "the list is empty"}
		}
	}
	if l.err != nil {
		return 0, l.err
	}
	return n, err
}

func (l *listReader) check() {
	l.lines++
	user, segments, has := strings.Cut(string(l.line), ",")
	l.line = l.line[:0]
	var id [16]byte
	// Zeros mean "no user" (decision 011, 12).
	if len(user) != hex.EncodedLen(len(id)) || strings.Trim(user, "0") == "" || !isHex(user) {
		l.err = &lineError{l.lines, "want a user number of 32 hex digits, not all zeros"}
		return
	}
	if !l.own {
		if has {
			l.err = &lineError{l.lines, "want only a user number"}
		}
		return
	}
	bad := slices.ContainsFunc(strings.Split(segments, ","), func(s string) bool {
		n, err := strconv.ParseUint(s, 10, 32)
		return err != nil || n == 0
	})
	if !has || bad {
		l.err = &lineError{l.lines, "want a user number and its segment numbers after commas"}
	}
}

func isHex(s string) bool {
	_, err := hex.DecodeString(s)
	return err == nil
}
