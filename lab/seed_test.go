package main

import (
	"io"
	"strings"
	"testing"
)

func TestSeedCommand(t *testing.T) {
	environ := []string{
		"DSP_CONFIG_DIR=../configs", "DSP_PROFILE=laptop", "DSP_LAB_FILES_DIR=" + t.TempDir(),
	}
	var logs strings.Builder
	if code := run(t.Context(), []string{"seed", "--campaigns", "100", "--profiles", "0"}, environ, &logs, io.Discard); code != exitOK {
		t.Fatalf("code %d: %s", code, logs.String())
	}
	if !strings.Contains(logs.String(), `"campaigns":100`) {
		t.Error(logs.String())
	}
	logs.Reset()
	if code := run(t.Context(), []string{"seed"}, nil, &logs, io.Discard); code != exitError ||
		!strings.Contains(logs.String(), "DSP_LAB_FILES_DIR") {
		t.Errorf("code %d: %s", code, logs.String())
	}
	for _, args := range [][]string{
		{"seed", "--campaigns", "0"}, {"seed", "--profiles", "-2"}, {"seed", "--campaign", "1"}, {"seed", "extra"},
	} {
		var stderr strings.Builder
		if code := run(t.Context(), args, environ, io.Discard, &stderr); code != exitUsage || stderr.Len() == 0 {
			t.Errorf("%v: code %d, %q", args, code, stderr.String())
		}
	}
}
