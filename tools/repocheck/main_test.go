package main

import "testing"

func TestSilences(t *testing.T) {
	for comment, want := range map[string]bool{
		"//nolint":                        true,
		"// nolint":                       true,
		"//NOLINT:Forbidigo":              true,
		"//nolint:all":                    true,
		"//nolint: errcheck, depguard":    true,
		"//nolint:forbidigo // a reason":  true,
		"//nolint // a reason":            true,
		"//nolint:errcheck":               false,
		"//nolint:errcheck // not all":    false,
		"// a word about nolint comments": false,
		"/* nolint */":                    false,
		// Forms that golangci-lint honors and that look harmless.
		"////nolint":            true,
		"/// nolint":            true,
		"// //nolint":           true,
		"//nolint :errcheck":    true,
		"//nolint errcheck":     true,
		"// // nolint:errcheck": false,
		"//nolint:allx":         true,
		"//nolint:":             true,
		"//nolintlint":          false,
	} {
		if got := silences(comment); got != want {
			t.Errorf("%q: %v, want %v", comment, got, want)
		}
	}
}
