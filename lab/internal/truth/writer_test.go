package truth

import "testing"

// Anything but one row for each request, written without a failure, is a
// problem that a run reports.
func TestReportProblem(t *testing.T) {
	good := Report{Added: 10, Written: 10, InTable: 10, Counted: true}
	if p := good.Problem(); p != "" {
		t.Error(p)
	}
	for name, spoil := range map[string]func(r *Report){
		"not counted": func(r *Report) { r.Counted = false },
		"a row lost":  func(r *Report) { r.InTable = 9 },
		"a row twice": func(r *Report) { r.InTable = 11 },
		"failed once": func(r *Report) { r.Failures = 1 },
	} {
		r := good
		spoil(&r)
		if r.Problem() == "" {
			t.Error(name)
		}
	}
}
