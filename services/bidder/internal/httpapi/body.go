package httpapi

import (
	"compress/gzip"
	"errors"
	"io"
	"strings"
	"sync"
)

// MaxBodyBytes bounds the body of a request both as it comes and after gzip.
//
// An ordinary request is about 2 KB, and real exchanges send hundreds of
// domains in badv: 64 KB leaves room for them. openrtb.Parse makes sorted sets
// of bcat, badv and sizes, so a long list costs its reading and sorting and no
// longer a walk for every candidate. Measured by BenchmarkWorstBody on one core
// of an i9-12900H, 50 000 campaigns, 290 of which match each of four
// impressions (TZ 6.1 has about 290), for bodies of 64 KB:
//
//	body                                   time
//	ordinary request                       0.3 ms
//	bcat or badv, any entries              1 to 2 ms
//	bcat, badv and site.cat together       4 ms
//	site.cat of one category repeated      9 ms (with 2000 matching: 10 ms)
//
// The budget of a request is 45 ms with tmax 100. A 1 MB body of 50 000 sizes
// or 90 000 impressions is still far out.
//
// One byte short of 64 KB: with the byte that finds a longer body the buffer is
// not over 64 KB and may go back to the pool (TZ 6.1).
const MaxBodyBytes = 64<<10 - 1

var (
	errTooLarge = errors.New("body is too large")
	errEncoding = errors.New("unknown content encoding")
)

// buffers is the memory of reading one body. The parsed request keeps no
// reference into it.
type buffers struct {
	data [MaxBodyBytes + 1]byte
	raw  io.LimitedReader // the compressed body
	gz   gzip.Reader
}

var pool = sync.Pool{New: func() any { return new(buffers) }}

func putBuffers(b *buffers) {
	b.raw.R = nil // the body of the request must not stay reachable
	pool.Put(b)
}

// read returns the body, uncompressed. It is valid until putBuffers.
func (b *buffers) read(body io.Reader, encoding string) ([]byte, error) {
	// The names of codings are not case sensitive (RFC 9110, 8.4.1).
	switch {
	case encoding == "" || strings.EqualFold(encoding, "identity"):
		return b.fill(body)
	case strings.EqualFold(encoding, "gzip"):
		b.raw = io.LimitedReader{R: body, N: MaxBodyBytes + 1}
		err := b.gz.Reset(&b.raw)
		var data []byte
		if err == nil {
			data, err = b.fill(&b.gz)
		}
		// An error after the limit of the compressed body is that of the limit.
		if b.raw.N <= 0 {
			return nil, errTooLarge
		}
		return data, err
	default:
		return nil, errEncoding
	}
}

func (b *buffers) fill(r io.Reader) ([]byte, error) {
	for n := 0; n < len(b.data); {
		m, err := r.Read(b.data[n:])
		n += m
		switch {
		case err == io.EOF && n < len(b.data):
			return b.data[:n], nil
		case err != nil && err != io.EOF:
			return nil, err
		}
	}
	return nil, errTooLarge
}
