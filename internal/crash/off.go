//go:build !crashtest

// Package crash lets tests stop the program dead at a named step. In a normal
// build it does nothing.
package crash

// Point marks a step at which a test may stop the program.
func Point(string) {}
