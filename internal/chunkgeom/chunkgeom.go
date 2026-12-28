// Package chunkgeom holds the rule for how many rows of a chunk a subsampled
// channel stores, shared by the readers and writers in package exr and by
// cmd/exrcheck, so that the validator cannot come to disagree with them.
package chunkgeom

// SampledRows counts how many of the scanlines in [y1, y2] a channel with the
// given ySampling stores: those whose coordinate is a multiple of it.
func SampledRows(y1, y2, ySampling int) int {
	if ySampling <= 1 {
		return y2 - y1 + 1
	}
	n := 0
	for y := y1; y <= y2; y++ {
		if y%ySampling == 0 {
			n++
		}
	}
	return n
}
