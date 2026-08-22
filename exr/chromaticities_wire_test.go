package exr

import (
	"math"
	"testing"

	"github.com/mrjoshuak/go-openexr/internal/xdr"
)

// TestChromaticitiesWireOrder pins the attribute's byte layout to the format's
// field order instead of to a round trip.
//
// The wire format is eight float32s: redX, redY, greenX, greenY, blueX, blueY,
// whiteX, whiteY (ImfChromaticitiesAttribute). A reader and writer that swap a
// pair identically round-trip perfectly — the swapped file just means something
// else to every other implementation. That shape carried the floatvector count
// prefix, the chroma encoding and the ACES matrices in this repository, so the
// bytes are asserted at their offsets here, and the gate makes the same
// comparison through exrheader and exrstdattr on real files.
func TestChromaticitiesWireOrder(t *testing.T) {
	c := Chromaticities{
		RedX: 0.64, RedY: 0.33, GreenX: 0.3, GreenY: 0.6,
		BlueX: 0.15, BlueY: 0.06, WhiteX: 0.3127, WhiteY: 0.329,
	}

	w := xdr.NewBufferWriter(32)
	WriteChromaticities(w, c)
	b := w.Bytes()
	if len(b) != 32 {
		t.Fatalf("chromaticities serialised to %d bytes, want 32", len(b))
	}

	at := func(i int) float32 {
		bits := uint32(b[i]) | uint32(b[i+1])<<8 | uint32(b[i+2])<<16 | uint32(b[i+3])<<24
		return math.Float32frombits(bits)
	}
	want := []struct {
		off  int
		name string
		v    float32
	}{
		{0, "redX", 0.64}, {4, "redY", 0.33},
		{8, "greenX", 0.3}, {12, "greenY", 0.6},
		{16, "blueX", 0.15}, {20, "blueY", 0.06},
		{24, "whiteX", 0.3127}, {28, "whiteY", 0.329},
	}
	for _, f := range want {
		if got := at(f.off); got != f.v {
			t.Errorf("byte offset %d holds %v, want %s = %v; the field order is the "+
				"format's, and a symmetric swap is invisible to any round trip",
				f.off, got, f.name, f.v)
		}
	}

	// And the reader must assign each wire position to the right field.
	r := xdr.NewReader(b)
	got, err := ReadChromaticities(r)
	if err != nil {
		t.Fatalf("ReadChromaticities: %v", err)
	}
	if got != c {
		t.Errorf("ReadChromaticities = %+v, want %+v", got, c)
	}
}
