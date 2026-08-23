package exr

import (
	"bytes"
	"testing"

	"github.com/mrjoshuak/go-openexr/half"
)

// BenchmarkReadHarnessFloor does everything benchmarkReadImage's timed loop
// does except the read itself.
//
// It exists to answer one question with a number rather than an argument: how
// much of that benchmark's reported allocation belongs to the benchmark. If the
// floor is above a target, no change to the library can reach the target on
// that instrument, and the honest response is to say so and fix the instrument
// rather than to chase the number.
func BenchmarkReadHarnessFloor(b *testing.B) {
	const w, h = 720, 576

	hdr := NewScanlineHeader(w, h)
	hdr.SetCompression(CompressionZIP)
	cl := NewChannelList()
	for _, n := range []string{"A", "B", "G", "R"} {
		cl.Add(Channel{Name: n, Type: PixelTypeHalf, XSampling: 1, YSampling: 1})
	}
	hdr.SetChannels(cl)

	fb, _ := AllocateChannels(cl, hdr.DataWindow())
	for _, n := range []string{"A", "B", "G", "R"} {
		s := fb.Get(n)
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				s.SetHalf(x, y, half.FromFloat32(float32(x+y)/float32(w+h)))
			}
		}
	}
	ws := &acesWriteSeeker{buf: new(bytes.Buffer)}
	wr, _ := NewScanlineWriter(ws, hdr)
	wr.SetFrameBuffer(fb)
	_ = wr.WritePixels(0, h-1)
	_ = wr.Close()
	data := ws.buf.Bytes()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f, err := Open(bytes.NewReader(data), int64(len(data)))
		if err != nil {
			b.Fatalf("Open: %v", err)
		}
		sr, err := NewScanlineReader(f)
		if err != nil {
			b.Fatalf("NewScanlineReader: %v", err)
		}
		readFB, _ := AllocateChannels(sr.Header().Channels(), sr.DataWindow())
		sr.SetFrameBuffer(readFB)
		// Deliberately no ReadPixels.
	}
}
