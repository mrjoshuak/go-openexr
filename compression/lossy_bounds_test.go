package compression

import (
	"encoding/binary"
	"math"
	"testing"

	"github.com/mrjoshuak/go-openexr/half"
)

// These tests hold the lossy codecs to the bounds the gate derives from their
// quantisation, at the Go level where the mutation harness can reach them.
//
// The derivations live in scripts/validate.sh's header and are summarised at
// each assertion. What matters about a derived bound is that it does not move
// when the code does: a bound fitted to observed error follows a regression
// downhill, a derived one stands still. The B44 bound is tight enough to bite —
// the mutation harness doubles the encoder's step and this test is what
// notices. The DWA bound is a factor of ~20 above observed error on smooth
// content, so it catches gross regressions only; the gate prints the measured
// maximum beside the bound on every run as the fine-grained witness, and that
// asymmetry is recorded rather than hidden.

// smoothHalfGradient fills a w*h half-pixel plane with content in [0.5, 0.97) —
// one binade, which is what the derived bounds are stated for: B44's guarantee
// is relative to each 4x4 block's own maximum, and a block spanning k binades
// trades dark-end precision proportionally.
//
// The within-block variation is deliberately large. The first version of this
// fixture was a gentle ramp and B44 reproduced it with zero error, because
// every block's range fitted the 6-bit differences at shift zero: a bound test
// whose subject never quantises measures nothing. Each 4x4 block here spans
// most of the binade, forcing a real shift, so the measured error is a live
// number the log prints beside the bound.
func smoothHalfGradient(w, h int) []byte {
	buf := make([]byte, w*h*2)
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			v := 0.5 + 0.03*float32(x+y)/float32(w+h-2) +
				0.42*float32((x%4)*4+(y%4))/15
			binary.LittleEndian.PutUint16(buf[(y*w+x)*2:], half.FromFloat32(v).Bits())
		}
	}
	return buf
}

func maxHalfError(t *testing.T, a, b []byte) float64 {
	t.Helper()
	if len(a) != len(b) {
		t.Fatalf("length mismatch: %d vs %d", len(a), len(b))
	}
	worst := 0.0
	for i := 0; i+1 < len(a); i += 2 {
		va := float64(half.FromBits(binary.LittleEndian.Uint16(a[i:])).Float32())
		vb := float64(half.FromBits(binary.LittleEndian.Uint16(b[i:])).Float32())
		if d := math.Abs(va - vb); d > worst {
			worst = d
		}
	}
	return worst
}

// TestB44ErrorWithinDerivedBound holds B44 to 2^-5 of full scale on smooth
// single-binade content.
//
// The derivation: B44 codes each 4x4 block as one base value plus 6-bit
// differences at a shared shift, choosing the smallest shift that fits.
// Reconstruction is off by at most half a step — the block's code range over
// 62, in half codes — and one half code is at most 2^-10 of the block's
// largest value, so a block spanning one binade reconstructs within 2^-5 of
// its own maximum. The fixture stays in [0.5, 1), one binade, maximum below
// full scale, so the bound applies as an absolute number.
func TestB44ErrorWithinDerivedBound(t *testing.T) {
	const w, h = 32, 32
	const bound = 0.03125 // 2^-5, derived above — not fitted to observation

	src := smoothHalfGradient(w, h)
	ch := []B44ChannelInfo{{
		Type: b44PixelTypeHalf, Width: w, Height: h,
		XSampling: 1, YSampling: 1,
	}}
	packed, err := B44Compress(src, ch, w, h, false)
	if err != nil {
		t.Fatalf("B44Compress: %v", err)
	}
	got, err := B44Decompress(packed, ch, w, h, len(src))
	if err != nil {
		t.Fatalf("B44Decompress: %v", err)
	}
	worst := maxHalfError(t, src, got)
	if worst > bound {
		t.Errorf("B44 worst error %g exceeds the derived bound %g; the bound comes "+
			"from the codec's 6-bit step at the smallest fitting shift, so exceeding "+
			"it means the encoder is quantising more coarsely than the format requires",
			worst, bound)
	}
	t.Logf("B44 worst error %g, derived bound %g", worst, bound)
}

// TestDWAErrorWithinDerivedBound holds DWA at the default compression level to
// 0.1 on smooth content.
//
// The derivation: at dwaCompressionLevel 45 the quantiser's base error is
// 45/100000, scaled per DCT coefficient by the JPEG luminance table normalised
// by its smallest entry (sum 3688, min 10 — see dwaJpegQuantY), summing to
// 0.166 over an 8x8 block; the orthonormal inverse DCT's basis peak of 1/4
// bounds a pixel's movement at 0.0415 in DWA's coding domain, whose slope
// against linear is at most about 2.2 at full scale: 0.091, rounded to 0.1.
//
// This bound is ~20x the observed error on this fixture. It is asserted anyway
// because it is the number that does not move when the code does; the gate
// prints the measured maximum beside it on every run for the finer signal.
func TestDWAErrorWithinDerivedBound(t *testing.T) {
	const w, h = 32, 32
	const bound = 0.1

	src := smoothHalfGradient(w, h)
	ch := []DwaChannel{{
		Name: "Y", PixelType: DwaPixelTypeHalf,
		XSampling: 1, YSampling: 1,
	}}
	packed, err := DWACompress(src, ch, 0, w-1, 0, h-1, 45)
	if err != nil {
		t.Fatalf("DWACompress: %v", err)
	}
	got := make([]byte, len(src))
	if err := DWADecompress(packed, ch, 0, w-1, 0, h-1, got); err != nil {
		t.Fatalf("DWADecompress: %v", err)
	}
	worst := maxHalfError(t, src, got)
	if worst > bound {
		t.Errorf("DWA worst error %g exceeds the derived bound %g", worst, bound)
	}
	t.Logf("DWA worst error %g, derived bound %g", worst, bound)
}
