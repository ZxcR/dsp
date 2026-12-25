package api

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

const user = "0123456789abcdef0123456789ABCDEF"

func TestListReader(t *testing.T) {
	long := strings.Repeat("1,", maxLine/2)
	for _, tt := range []struct {
		name, text string
		own        bool
		line       int // of the error, -1: no error
	}{
		{"one", user + "\n", false, -1},
		{"no last newline", user + "\n" + user, false, -1},
		{"segments", user + ",1\n" + user + ",2,4294967295\n", true, -1},
		{"empty", "", false, 0},
		{"empty with own", "", true, 0},
		{"blank line", user + "\n\n" + user, false, 2},
		{"only newline", "\n", false, 1},
		{"short", user[1:], false, 1},
		{"long user", user + "0", false, 1},
		{"not hex", "g" + user[1:], false, 1},
		{"zeros", strings.Repeat("0", 32), false, 1},
		{"crlf", user + "\r\n", false, 1},
		{"space", user + " \n", false, 1},
		{"bom", "\ufeff" + user, false, 1},
		{"segments where none are wanted", user + ",1", false, 1},
		{"no segments", user, true, 1},
		{"empty segment", user + ",1,", true, 1},
		{"segment zero", user + ",0", true, 1},
		{"segment too large", user + ",4294967296", true, 1},
		{"segment not a number", user + ",a", true, 1},
		{"the third line", user + "\n" + user + "\nx\n", false, 3},
		{"too long a line", user + "," + long + "1", true, 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// Whole and byte by byte: lines are cut anywhere.
			for _, source := range []io.Reader{
				strings.NewReader(tt.text), iotest.OneByteReader(strings.NewReader(tt.text)),
				iotest.DataErrReader(strings.NewReader(tt.text)),
			} {
				if tt.name == "too long a line" && source != nil {
					source = strings.NewReader(tt.text)
				}
				var out bytes.Buffer
				_, err := io.Copy(&out, &listReader{r: source, own: tt.own})
				var wrong *lineError
				switch {
				case tt.line < 0:
					if err != nil || out.String() != tt.text {
						t.Fatalf("got %v, %d of %d bytes", err, out.Len(), len(tt.text))
					}
				case !errors.As(err, &wrong) || wrong.line != tt.line:
					t.Fatalf("got %v, want an error of line %d", err, tt.line)
				}
			}
		})
	}
}
