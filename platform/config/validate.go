package config

import (
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"strings"
	"unicode"
)

// maxGlobalBidMicros bounds bidder.global_max_bid_micros, the protection from a
// wrong price: 1000 roubles for one impression.
const maxGlobalBidMicros = 1_000_000_000

// validate checks that every required setting has a value and that the values
// with a known range are inside it. An explicit zero is a value.
func validate(cfg *Config, set map[string]bool) error {
	for _, s := range settings(reflect.ValueOf(cfg).Elem()) {
		// Only bidder.admin_addr is required, and it is checked below: the
		// other programs fall back to it.
		if s.optional || strings.HasSuffix(s.key, ".admin_addr") {
			continue
		}
		if !set[envName(s.key)] {
			return fmt.Errorf("key %q is not set", s.key)
		}
	}
	b := cfg.Bidder
	switch {
	case b.AdminAddr == "":
		return errors.New("bidder.admin_addr is not set")
	case b.GlobalMaxBidMicros <= 0 || b.GlobalMaxBidMicros > maxGlobalBidMicros:
		return fmt.Errorf("bidder.global_max_bid_micros: want from 1 to %d", maxGlobalBidMicros)
	case b.DebugDelayMS < 0:
		return errors.New("bidder.debug_delay_ms: want 0 or more")
	case !(b.DebugDelayShare >= 0 && b.DebugDelayShare <= 1): // also rejects NaN
		return errors.New("bidder.debug_delay_share: want from 0 to 1")
	}
	// The links go into the markup of an ad as they are, so they may hold
	// nothing to escape, and tracker appends its path and query to them.
	if b.EventURL != "" && (!isHTTPURL(b.EventURL) || strings.ContainsAny(b.EventURL, "?#\"'`<>&$\\")) {
		return errors.New(`bidder.event_url: want a plain http or https address without ?, #, quotes and spaces`)
	}
	if cfg.Obs.PyroscopeURL != "" && !isHTTPURL(cfg.Obs.PyroscopeURL) {
		return errors.New("obs.pyroscope_url: want an http or https address without user and spaces")
	}
	return nil
}

// isHTTPURL accepts an http or https address with a host and without a user:
// these addresses are not secrets and must not carry one.
func isHTTPURL(s string) bool {
	if strings.ContainsFunc(s, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return false
	}
	u, err := url.Parse(s)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" && u.User == nil
}
