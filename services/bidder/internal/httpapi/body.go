package httpapi

import (
	"compress/gzip"
	"errors"
	"io"
	"sync"
)

// MaxBodyBytes bounds the body of a request both as it comes and after gzip.
//
// An ordinary request is about 2 KB; 8 KB leaves room for long lists of bcat,
// badv and schain. What costs time is a list that the engine walks through for
// every candidate: bcat, then badv, of the shortest entries. Measured by
// BenchmarkWorstBody on one core of an i9-12900H with 50 000 campaigns, 290 of
// which match each of four impressions (TZ 6.1 has about 290):
//
//	body                 8 KB     16 KB
//	ordinary request     0.2 ms
//	bcat of "" entries   25 ms    46 ms
//	badv of "" entries   9 ms     18 ms
//
// The budget of a request is 45 ms with tmax 100, so 16 KB would not fit and a
// 1 MB body of 50 000 sizes or 90 000 impressions is far out. No limit of the
// body protects from a snapshot where thousands of campaigns match: with 2000
// the same 8 KB of bcat take 170 ms.
const MaxBodyBytes = 8 << 10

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
	switch encoding {
	case "", "identity":
		return b.fill(body)
	case "gzip":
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
