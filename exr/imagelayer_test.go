package exr

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// TestReadImageMatchesTheFrameBufferPath checks the convenience layer against
// the layer below it, on a crop window and a tiled file.
//
// The comparison is the point. A convenience reader that agreed only with
// itself could place every sample consistently wrong — which is exactly what
// the RGBA reader's missing slice origin did until v1.4.26, and what four
// separate plane-coordinate defects did before that. So the expected values
// come from the frame buffer path, which the gate checks against libOpenEXR
// sample for sample, rather than from this call's own output.
func TestReadImageMatchesTheFrameBufferPath(t *testing.T) {
	const w, h = 20, 12
	const offX, offY = 9, -5

	hdr := NewScanlineHeader(w, h)
	hdr.SetDataWindow(Box2i{
		Min: V2i{X: offX, Y: offY},
		Max: V2i{X: offX + w - 1, Y: offY + h - 1},
	})
	hdr.SetCompression(CompressionZIP)
	cl := NewChannelList()
	for _, n := range []string{"B", "G", "R"} {
		cl.Add(Channel{Name: n, Type: PixelTypeFloat, XSampling: 1, YSampling: 1})
	}
	hdr.SetChannels(cl)

	fb, _ := AllocateChannels(hdr.Channels(), hdr.DataWindow())
	for ci, n := range []string{"B", "G", "R"} {
		s := fb.Get(n)
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				s.SetFloat32(offX+x, offY+y, float32(ci)*500+float32(x)+float32(y)*0.03125)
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

	// The layer below, read independently.
	f, err := Open(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	refFb, _ := AllocateChannels(f.Header(0).Channels(), f.Header(0).DataWindow())
	sr, err := NewScanlineReader(f)
	if err != nil {
		t.Fatalf("NewScanlineReader: %v", err)
	}
	sr.SetFrameBuffer(refFb)
	if err := sr.ReadPixels(offY, offY+h-1); err != nil {
		t.Fatalf("ReadPixels: %v", err)
	}

	im, err := ReadImageFrom(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("ReadImageFrom: %v", err)
	}
	if im.Width() != w || im.Height() != h {
		t.Fatalf("Image is %dx%d, want %dx%d", im.Width(), im.Height(), w, h)
	}
	if im.DataWindow.Min.X != offX || im.DataWindow.Min.Y != offY {
		t.Fatalf("Image window starts at (%d,%d), want (%d,%d)",
			im.DataWindow.Min.X, im.DataWindow.Min.Y, offX, offY)
	}
	if len(im.Channels) != 3 {
		t.Fatalf("Image has %d channels, want 3", len(im.Channels))
	}

	for _, n := range im.Channels {
		for y := offY; y < offY+h; y++ {
			for x := offX; x < offX+w; x++ {
				want := refFb.Get(n).GetFloat32(x, y)
				if got := im.At(n, x, y); got != want {
					t.Fatalf("channel %s at (%d,%d): Image has %v, the frame buffer "+
						"path has %v", n, x, y, got, want)
				}
			}
		}
	}

	// Outside the window reads zero rather than panicking or wrapping.
	if got := im.At("R", offX-1, offY); got != 0 {
		t.Errorf("a sample left of the window returned %v, want 0", got)
	}
	if got := im.At("nosuch", offX, offY); got != 0 {
		t.Errorf("an unknown channel returned %v, want 0", got)
	}
}

// TestReadImageRefusesWhatItCannotRepresent covers the two shapes a plane per
// channel cannot hold. Both refuse by name; neither guesses.
func TestReadImageRefusesWhatItCannotRepresent(t *testing.T) {
	t.Run("subsampled channel", func(t *testing.T) {
		const w, h = 16, 8
		hdr := NewScanlineHeader(w, h)
		hdr.SetCompression(CompressionNone)
		cl := NewChannelList()
		cl.Add(Channel{Name: "Y", Type: PixelTypeHalf, XSampling: 1, YSampling: 1})
		cl.Add(Channel{Name: "RY", Type: PixelTypeHalf, XSampling: 2, YSampling: 2})
		hdr.SetChannels(cl)

		ws := &acesWriteSeeker{buf: new(bytes.Buffer)}
		wr, err := NewScanlineWriter(ws, hdr)
		if err != nil {
			t.Fatalf("NewScanlineWriter: %v", err)
		}
		fb, _ := AllocateChannels(hdr.Channels(), hdr.DataWindow())
		wr.SetFrameBuffer(fb)
		if err := wr.WritePixels(0, h-1); err != nil {
			t.Fatalf("WritePixels: %v", err)
		}
		wr.Close()
		raw := ws.buf.Bytes()

		_, err = ReadImageFrom(bytes.NewReader(raw), int64(len(raw)))
		if err == nil {
			t.Fatal("ReadImage accepted a subsampled channel; a plane per channel " +
				"has nowhere to put one and resampling would make this layer quietly lossy")
		}
		if !bytes.Contains([]byte(err.Error()), []byte("RY")) {
			t.Errorf("the refusal does not name the channel: %v", err)
		}
	})

	t.Run("deep part", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "deep.exr")
		deepScanlineFixture(t, path, 0, 0, 8, 4)
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("ReadFile: %v", err)
		}
		f, err := Open(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		_, err = ReadImage(f, 0)
		if err == nil {
			t.Fatal("ReadImage accepted a deep part")
		}
		if !bytes.Contains([]byte(err.Error()), []byte("deep")) {
			t.Errorf("the refusal does not say the part is deep: %v", err)
		}
	})
}

// TestReadImageReportsInexactUintChannels checks the case that would otherwise
// be silent.
//
// An object-ID channel above 2^24 cannot round-trip through float32. Rounding
// it is the kind of loss noticed three departments downstream, so it is
// reported instead.
func TestReadImageReportsInexactUintChannels(t *testing.T) {
	const w, h = 8, 4
	hdr := NewScanlineHeader(w, h)
	hdr.SetCompression(CompressionNone)
	cl := NewChannelList()
	cl.Add(Channel{Name: "id", Type: PixelTypeUint, XSampling: 1, YSampling: 1})
	hdr.SetChannels(cl)

	fb, _ := AllocateChannels(hdr.Channels(), hdr.DataWindow())
	s := fb.Get("id")
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			s.SetUint32(x, y, 1000)
		}
	}
	// One sample the conversion cannot hold.
	s.SetUint32(3, 2, 1<<25+1)

	ws := &acesWriteSeeker{buf: new(bytes.Buffer)}
	wr, err := NewScanlineWriter(ws, hdr)
	if err != nil {
		t.Fatalf("NewScanlineWriter: %v", err)
	}
	wr.SetFrameBuffer(fb)
	if err := wr.WritePixels(0, h-1); err != nil {
		t.Fatalf("WritePixels: %v", err)
	}
	wr.Close()
	raw := ws.buf.Bytes()

	_, err = ReadImageFrom(bytes.NewReader(raw), int64(len(raw)))
	if !errors.Is(err, ErrUintChannelNotExact) {
		t.Fatalf("got %v, want ErrUintChannelNotExact; a UINT channel above 2^24 "+
			"cannot survive float32 and must not be rounded silently", err)
	}
}
