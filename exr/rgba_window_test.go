package exr

import (
	"bytes"
	"testing"
)

// TestRGBAReaderHandlesACropWindow covers the convenience reader against a data
// window that does not start at the origin.
//
// A crop window is ordinary in VFX — a render that only computed part of the
// frame — and RGBAInputFile is the simplest API in this package, so it is the
// one a caller reaches for first. The question this pins is not whether the
// reader is fast but whether it is honest: the samples must be the ones that
// were written, or the call must fail. Returning a plausible image built from
// the wrong pixels is the outcome nothing downstream can detect.
func TestRGBAReaderHandlesACropWindow(t *testing.T) {
	const w, h = 16, 8
	const offX, offY = 13, -7

	hdr := NewScanlineHeader(w, h)
	hdr.SetDataWindow(Box2i{
		Min: V2i{X: offX, Y: offY},
		Max: V2i{X: offX + w - 1, Y: offY + h - 1},
	})
	hdr.SetCompression(CompressionNone)
	cl := NewChannelList()
	for _, n := range []string{"A", "B", "G", "R"} {
		cl.Add(Channel{Name: n, Type: PixelTypeFloat, XSampling: 1, YSampling: 1})
	}
	hdr.SetChannels(cl)

	// A sample function of both coordinates and the channel, so a transposition,
	// a channel swap or a dropped origin cannot leave the values unchanged.
	want := func(ci, x, y int) float32 {
		return float32(ci)*100 + float32(x) + float32(y)*0.125
	}

	fb, _ := AllocateChannels(hdr.Channels(), hdr.DataWindow())
	for ci, n := range []string{"R", "G", "B", "A"} {
		s := fb.Get(n)
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				s.SetFloat32(offX+x, offY+y, want(ci, x, y))
			}
		}
	}

	ws := &acesWriteSeeker{buf: new(bytes.Buffer)}
	wr, err := NewScanlineWriter(ws, hdr)
	if err != nil {
		t.Fatalf("NewScanlineWriter: %v", err)
	}
	wr.SetFrameBuffer(fb)
	if err := wr.WritePixels(offY, offY+h-1); err != nil {
		t.Fatalf("WritePixels: %v", err)
	}
	if err := wr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	raw := ws.buf.Bytes()

	f, err := Open(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	in, err := NewRGBAInputFile(f)
	if err != nil {
		t.Fatalf("NewRGBAInputFile: %v", err)
	}
	img, err := in.ReadRGBA()
	if err != nil {
		// This was a t.Skip while the reader could only refuse: the probe was
		// measuring which of the two honest answers it gave. Now that it reads
		// crop windows, a refusal is a regression to the old behaviour and has
		// to fail — a skip here would have let the mutation harness disable the
		// slice origin and see nothing, which is exactly what it did.
		t.Fatalf("ReadRGBA refused a crop window: %v", err)
	}

	b := img.Bounds()
	if b.Dx() != w || b.Dy() != h {
		t.Fatalf("ReadRGBA returned %dx%d, want %dx%d", b.Dx(), b.Dy(), w, h)
	}
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			r, g, bb, a := img.RGBA(b.Min.X+x, b.Min.Y+y)
			got := [4]float32{r, g, bb, a}
			for ci := range got {
				if got[ci] != want(ci, x, y) {
					t.Fatalf("pixel (%d,%d) channel %d = %v, want %v; the data "+
						"window starts at (%d,%d) and the convenience reader "+
						"must either honour that or refuse",
						x, y, ci, got[ci], want(ci, x, y), offX, offY)
				}
			}
		}
	}
}
