package exr

import (
	"bytes"
	"testing"

	"github.com/mrjoshuak/go-openexr/half"
)

// BenchmarkReadPixelsOnly times ReadPixels and nothing else.
//
// It exists because the two instruments used before it both measured setup.
// BenchmarkRead_ZIP_Half opens the file and allocates a destination frame
// buffer inside its timed loop, and scripts/exrbench does the same; for a
// 1024x1024 three-channel half image that allocation alone is 6 MB, and
// measurement showed the parallel decode was about 900 microseconds of a
// 5.9 millisecond "read". A scaling number taken from either one is mostly a
// scaling number for malloc.
//
// So the file is written once, opened once, and the destination allocated once,
// outside the timer. What is left inside it is the work a caller who reuses
// buffers across frames actually pays per frame — which is also the caller this
// library is for.
//
// The image is deliberately large enough to hold more chunks than there are
// cores: at 16 rows per ZIP chunk a 1024-row part is 64 chunks, so every worker
// has several and the measurement is not dominated by one straggler.
func BenchmarkReadPixelsOnly(b *testing.B) {
	const w, h = 1024, 1024

	hdr := NewScanlineHeader(w, h)
	hdr.SetCompression(CompressionZIP)
	cl := NewChannelList()
	for _, n := range []string{"B", "G", "R"} {
		cl.Add(Channel{Name: n, Type: PixelTypeHalf, XSampling: 1, YSampling: 1})
	}
	hdr.SetChannels(cl)

	fb, _ := AllocateChannels(cl, hdr.DataWindow())
	for _, n := range []string{"B", "G", "R"} {
		s := fb.Get(n)
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				s.SetHalf(x, y, half.FromFloat32(float32((x*13+y*7)%251)/251))
			}
		}
	}

	ws := &acesWriteSeeker{buf: new(bytes.Buffer)}
	wr, err := NewScanlineWriter(ws, hdr)
	if err != nil {
		b.Fatalf("NewScanlineWriter: %v", err)
	}
	wr.SetFrameBuffer(fb)
	if err := wr.WritePixels(0, h-1); err != nil {
		b.Fatalf("WritePixels: %v", err)
	}
	if err := wr.Close(); err != nil {
		b.Fatalf("Close: %v", err)
	}
	raw := ws.buf.Bytes()

	// Everything above is setup. Everything below the ResetTimer is one frame's
	// read into a destination the caller already owns.
	f, err := Open(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	readFB, _ := AllocateChannels(f.Header(0).Channels(), f.Header(0).DataWindow())
	sr, err := NewScanlineReader(f)
	if err != nil {
		b.Fatalf("NewScanlineReader: %v", err)
	}
	sr.SetFrameBuffer(readFB)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := sr.ReadPixels(0, h-1); err != nil {
			b.Fatalf("ReadPixels: %v", err)
		}
	}
}
