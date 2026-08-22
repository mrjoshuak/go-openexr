package main

import "testing"

// TestPreviewToneCurveMatchesTheReference pins the tone curve to values
// measured from the shipped exrmakepreview binary.
//
// The values are literals, taken by running the reference on constant fixtures
// and reading the first preview byte back. They are here rather than only in
// the gate because the gate needs the reference installed and this does not: a
// contributor without libOpenEXR still gets told when the curve moves.
//
// The important thing about this table is where it does and does not
// discriminate. OpenEXR's documentation gives the same expression without the
// highlight knee, calling it a simplified version of what exrdisplay does, and
// that simplified version is what this tool shipped with. It agrees with the
// reference exactly at 0.0, 0.05, 0.1 and 0.18 — so a fixture at mid grey, the
// obvious thing to test with, passes either way — and diverges by 5 at 0.5, 20
// at 1.0 and 52 at 2.0. The bright end is the whole test.
func TestPreviewToneCurveMatchesTheReference(t *testing.T) {
	cases := []struct {
		linear float64
		want   byte
	}{
		{0.0, 0},
		{0.05, 47},
		{0.1, 64},
		{0.18, 84}, // the exposure pivot: knee and no-knee agree here
		{0.25, 97},
		{0.5, 129}, // simplified gamma gives 134
		{1.0, 164}, // simplified gamma gives 184
		{2.0, 200}, // simplified gamma gives 252
		{8.0, 255}, // clamped
		{-1.0, 0},  // negatives clamp to zero going in
	}
	for _, c := range cases {
		if got := gammaByte(c.linear); got != c.want {
			t.Errorf("gammaByte(%g) = %d, the reference exrmakepreview gives %d",
				c.linear, got, c.want)
		}
	}
}
