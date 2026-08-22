package compression

import "testing"

// shiftRoundReference is the arithmetic ImfB44Compressor.cpp performs, in int,
// written out plainly so the vectorised path has something to be wrong against.
func shiftRoundReference(d *[16]uint16, t *[16]uint16, tMax uint16, shift uint) {
	a := (1 << shift) - 1
	shiftP1 := shift + 1
	tMaxInt := int(tMax)
	for i := 0; i < 16; i++ {
		x := (tMaxInt - int(t[i])) << 1
		d[i] = uint16((x + a + ((x >> shiftP1) & 1)) >> shiftP1)
	}
}

// TestShiftRoundSIMDMatchesReferenceWidth is the regression guard for the
// defect that removed the vectorised B44 pack in v1.4.2.
//
// That routine computed in 16-bit lanes what the reference computes in int, so
// (tMax - t[i]) << 1 wrapped at 65536 whenever the block's ordered range
// exceeded 32767. The wrap is silent: the encoder still produces a well-formed
// B44 block, just not the one the reference produces, and only on amd64.
//
// The first case below is exactly that — tMax at the top of the range and
// samples at the bottom, so the doubled difference lands past 65536. A 16-bit
// implementation returns small values where the reference returns large ones.
// The remaining cases sweep every shift the encoder's search can reach and a
// deterministic spread of block shapes, because the bug was range-dependent
// rather than value-dependent and a fixture of one shape would have missed it.
//
// This runs on every architecture: on arm64 it checks the scalar unrolled
// version against the same reference, which costs nothing and means the file
// is not dead weight on the machine most of this work happens on.
func TestShiftRoundSIMDMatchesReferenceWidth(t *testing.T) {
	type block struct {
		name string
		tMax uint16
		vals [16]uint16
	}

	blocks := []block{
		{
			// The wrap case: tMax - t[i] reaches 65535, doubled to 131070.
			name: "full range, the case that wrapped",
			tMax: 0xFFFF,
			vals: [16]uint16{0, 1, 2, 0x7FFF, 0x8000, 0x8001, 0xBFFF, 0xC000,
				0xFFFE, 0xFFFF, 0x4000, 0x2000, 0x1000, 0x0800, 0x0400, 0x0200},
		},
		{
			name: "just over the 16-bit boundary",
			tMax: 0x8001,
			vals: [16]uint16{0, 0, 0, 0, 1, 1, 1, 1,
				0x4000, 0x4000, 0x8000, 0x8001, 2, 3, 4, 5},
		},
		{
			name: "narrow, which the old routine also got right",
			tMax: 0x0040,
			vals: [16]uint16{0x0000, 0x0010, 0x0020, 0x0030, 0x0040, 0x003F, 0x0001, 0x0002,
				0x0003, 0x0004, 0x0005, 0x0006, 0x0007, 0x0008, 0x0009, 0x000A},
		},
		{
			name: "all equal",
			tMax: 0x1234,
			vals: [16]uint16{0x1234, 0x1234, 0x1234, 0x1234, 0x1234, 0x1234, 0x1234, 0x1234,
				0x1234, 0x1234, 0x1234, 0x1234, 0x1234, 0x1234, 0x1234, 0x1234},
		},
	}

	// A deterministic spread, so the sweep is wide without being random.
	for k := 0; k < 24; k++ {
		var b block
		b.name = "generated"
		b.tMax = uint16(0xFFFF - k*2731)
		for i := 0; i < 16; i++ {
			b.vals[i] = uint16((int(b.tMax) * i * (k + 1) / 41) % (int(b.tMax) + 1))
		}
		blocks = append(blocks, b)
	}

	for _, b := range blocks {
		for shift := uint(0); shift <= 16; shift++ {
			var got, want [16]uint16
			vals := b.vals
			shiftRoundSIMD(&got, &vals, b.tMax, shift)
			shiftRoundReference(&want, &vals, b.tMax, shift)
			if got != want {
				t.Fatalf("%s, shift %d:\n got  %v\n want %v\n"+
					"the reference does this arithmetic in int; a lane narrower than "+
					"32 bits wraps for a block this wide", b.name, shift, got, want)
			}
		}
	}
}
