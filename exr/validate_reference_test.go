package exr

import (
	"errors"
	"math"
	"testing"
)

// TestValidateMatchesTheReferenceBoundary pins Validate() to the boundary
// libOpenEXR actually enforces — on both sides.
//
// The gap this closes: Validate() accepted a pixelAspectRatio of zero and an
// empty display window, so this library could write a file the reference
// refuses outright with "Unable to open ... for read". A loud failure, but at
// the far end of somebody's pipeline rather than at the write that caused it.
//
// Every row here is a measurement, not a reading of the reference's source:
// each value was written into a file (by this library while it still allowed
// them, or by hand once it did not) and handed to libOpenEXR 3.4.14. Two rows
// are as important as the rest and easy to get wrong in the other direction —
// the reference ACCEPTS a screenWindowWidth of zero and of NaN, so refusing
// those would make this library stricter than the thing it is matching, which
// is its own kind of divergence. NaN falls out naturally: it compares false
// against zero, so a plain negative check passes it exactly as the reference's
// does.
func TestValidateMatchesTheReferenceBoundary(t *testing.T) {
	nan := float32(math.NaN())
	inf := float32(math.Inf(1))

	base := func() *Header {
		h := NewScanlineHeader(8, 8)
		h.SetCompression(CompressionNone)
		cl := NewChannelList()
		cl.Add(Channel{Name: "Y", Type: PixelTypeHalf, XSampling: 1, YSampling: 1})
		h.SetChannels(cl)
		return h
	}

	cases := []struct {
		name    string
		mutate  func(*Header)
		refused bool
		wantErr error
	}{
		{"control", func(h *Header) {}, false, nil},
		{"pixelAspectRatio zero", func(h *Header) { h.SetPixelAspectRatio(0) }, true, ErrInvalidPixelAspectRatio},
		{"pixelAspectRatio negative", func(h *Header) { h.SetPixelAspectRatio(-1) }, true, ErrInvalidPixelAspectRatio},
		{"pixelAspectRatio NaN", func(h *Header) { h.SetPixelAspectRatio(nan) }, true, ErrInvalidPixelAspectRatio},
		{"pixelAspectRatio +Inf", func(h *Header) { h.SetPixelAspectRatio(inf) }, true, ErrInvalidPixelAspectRatio},
		{"display window empty", func(h *Header) {
			h.SetDisplayWindow(Box2i{Min: V2i{X: 5, Y: 5}, Max: V2i{X: 2, Y: 2}})
		}, true, ErrEmptyDisplayWindow},
		{"screenWindowWidth negative", func(h *Header) { h.SetScreenWindowWidth(-1) }, true, ErrNegativeScreenWindow},
		// The reference accepts both of these; so must we.
		{"screenWindowWidth zero", func(h *Header) { h.SetScreenWindowWidth(0) }, false, nil},
		{"screenWindowWidth NaN", func(h *Header) { h.SetScreenWindowWidth(nan) }, false, nil},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := base()
			c.mutate(h)
			err := h.Validate()
			if c.refused {
				if err == nil {
					t.Fatalf("Validate accepted %s; libOpenEXR refuses such a file outright", c.name)
				}
				if c.wantErr != nil && !errors.Is(err, c.wantErr) {
					t.Errorf("Validate refused %s with %v; want %v", c.name, err, c.wantErr)
				}
			} else if err != nil {
				t.Fatalf("Validate refused %s (%v); libOpenEXR accepts such a file, and "+
					"refusing more than the reference is its own divergence", c.name, err)
			}
		})
	}
}
