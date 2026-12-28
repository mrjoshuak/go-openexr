package exr

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrjoshuak/go-openexr/compression"
)

// TestHTJ2KReferenceUintReadIsAnError reads a UINT file the reference wrote.
// This library used to return the bits of float32 numbers for its samples and
// no error: R is 429497 throughout and read as 1221703456.
//
// The fixture is constant because OpenEXR 3.5 divides its tiles, and a constant
// chunk is the only divided kind the tile-part check lets through to this one.
func TestHTJ2KReferenceUintReadIsAnError(t *testing.T) {
	saved := GetParallelConfig()
	defer SetParallelConfig(saved)

	for _, workers := range []int{1, 4} {
		SetParallelConfig(ParallelConfig{NumWorkers: workers, GrainSize: 1})

		f, err := OpenFile(filepath.Join(conformanceDir, "constant_uint_htj2k32.exr"))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		r, err := NewScanlineReader(f)
		if err != nil {
			t.Fatal(err)
		}
		dw := r.DataWindow()
		fb, buffers := AllocateChannels(r.Header().Channels(), dw)
		if len(buffers) != 3 {
			t.Fatalf("%d channel buffers, want 3", len(buffers))
		}
		for _, b := range buffers {
			for i := range b {
				b[i] = 0xA5
			}
		}
		r.SetFrameBuffer(fb)

		err = r.ReadPixels(int(dw.Min.Y), int(dw.Max.Y))
		if !errors.Is(err, compression.ErrHTJ2KUnsupported) {
			t.Errorf("%d workers: ReadPixels returned %v, want ErrHTJ2KUnsupported", workers, err)
		}
		for ch, b := range buffers {
			if n := bytes.Count(b, []byte{0xA5}); n != len(b) {
				t.Errorf("%d workers: channel %s: %d of %d bytes were written before the error",
					workers, ch, len(b)-n, len(b))
			}
		}
		if _, err := f.ReadRegion(0, dw); !errors.Is(err, compression.ErrHTJ2KUnsupported) {
			t.Errorf("ReadRegion returned %v, want ErrHTJ2KUnsupported", err)
		}
	}
}

// TestHTJ2KOwnUintStillReads: UINT files this library writes carry the point
// transform and must keep reading, over the whole 32-bit range.
func TestHTJ2KOwnUintStillReads(t *testing.T) {
	const w, h = 37, 40
	want := make([]uint32, w*h)
	for i := range want {
		want[i] = uint32(i) * 2909497 // passes 2^32, so every bit is used
	}
	for _, comp := range []Compression{CompressionHTJ2K256, CompressionHTJ2K32} {
		hdr := NewScanlineHeader(w, h)
		hdr.SetCompression(comp)
		cl := NewChannelList()
		cl.Add(Channel{Name: "id", Type: PixelTypeUint, XSampling: 1, YSampling: 1})
		hdr.SetChannels(cl)
		out := &seekableWriter{Buffer: &bytes.Buffer{}}
		wr, err := NewScanlineWriter(out, hdr)
		if err != nil {
			t.Fatal(err)
		}
		fb := NewFrameBuffer()
		fb.Set("id", NewSliceFromUint32(append([]uint32{}, want...), w, h))
		wr.SetFrameBuffer(fb)
		if err := wr.WritePixels(0, h-1); err != nil {
			t.Fatal(err)
		}
		if err := wr.Close(); err != nil {
			t.Fatal(err)
		}

		f, err := OpenReader(bytes.NewReader(out.Buffer.Bytes()), int64(out.Buffer.Len()))
		if err != nil {
			t.Fatal(err)
		}
		r, err := NewScanlineReader(f)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]uint32, w*h)
		fb = NewFrameBuffer()
		fb.Set("id", NewSliceFromUint32(got, w, h))
		r.SetFrameBuffer(fb)
		if err := r.ReadPixels(0, h-1); err != nil {
			t.Fatalf("%v: %v", comp, err)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%v: sample %d is %d, want %d", comp, i, got[i], want[i])
			}
		}
	}
}
