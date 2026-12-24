// Package violations tries the rules of the repository on deliberate
// violations: its test breaks a copy of the repository and runs the targets of
// the Makefile there, expecting each failure for its own reason.
package violations
