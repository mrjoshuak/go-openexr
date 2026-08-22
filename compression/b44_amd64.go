//go:build amd64

package compression

// toOrderedSIMD converts 16 half-float values from sign-magnitude to ordered representation.
// Uses SSE2 SIMD instructions to process 8 values at a time.
// The ordered representation makes comparison operations work correctly:
// - NaN/Inf (exponent all 1s) -> 0x8000
// - Negative values -> bitwise NOT of original
// - Positive values -> original with high bit set
//
//go:noescape
func toOrderedSIMD(dst, src *[16]uint16)

// findMaxSIMD finds the maximum value among 16 uint16 values.
// Uses SSE2 PMAXUW for horizontal reduction.
//
//go:noescape
func findMaxSIMD(src *[16]uint16) uint16

// fromOrderedSIMD converts 16 values from ordered back to sign-magnitude representation.
// This is the inverse of toOrderedSIMD.
//
//go:noescape
func fromOrderedSIMD(dst, src *[16]uint16)

// shiftRoundSIMD computes d[i] = shiftAndRound(tMax - t[i], shift) for 16 values.
//
// SSE2, in 32-bit lanes. The version removed in v1.4.2 computed the whole
// expression in 16-bit lanes, so (tMax - t[i]) << 1 wrapped at 65536 whenever
// the block's ordered range exceeded 32767, producing non-conforming B44 on
// amd64 only; nothing caught it because the conformance gate ran on arm64,
// where this has always been scalar. The reference does the arithmetic in int
// (ImfB44Compressor.cpp), which is what 32-bit lanes reproduce exactly.
//
// It is held to that by TestShiftRoundSIMDMatchesReferenceWidth, which feeds
// it the wide-range blocks the old routine got wrong, and by the whole suite
// running under GOARCH=amd64 rather than by inspection.
//
//go:noescape
func shiftRoundSIMD(d *[16]uint16, t *[16]uint16, tMax uint16, shift uint)
