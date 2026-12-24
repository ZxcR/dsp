// Package profile is what the engine reads about a user. The real reading comes
// with profiler (TZ 6.6); until then Stub knows nothing about anyone.
package profile

import (
	"context"
	"time"

	"dsp-lab/platform/token"
)

// Profile of a user. The zero value is an empty profile, the usual case of a
// user seen for the first time.
type Profile struct {
	Segments []uint32          // the live ones
	Shows    map[uint64]uint32 // ShowKey to the number of shows
}

// Fetcher reads the profile of one user. It returns before the deadline of ctx.
// An unknown user is an empty profile and no error.
type Fetcher interface {
	Fetch(ctx context.Context, user token.UserID) (Profile, error)
}

// ShowKey is the key of Profile.Shows: the campaign and the number of the
// window of windowHours hours that business time is in. ok is false for a
// window of no length.
func ShowKey(campaignID, windowHours uint32, business time.Time) (key uint64, ok bool) {
	if windowHours == 0 {
		return 0, false
	}
	window := business.UnixMilli() / (int64(windowHours) * time.Hour.Milliseconds())
	return uint64(campaignID)<<32 | uint64(uint32(window)), true
}

// Stub returns an empty profile.
type Stub struct{}

// Fetch implements Fetcher.
func (Stub) Fetch(context.Context, token.UserID) (Profile, error) { return Profile{}, nil }
