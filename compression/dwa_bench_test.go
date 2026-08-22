package compression

import (
	"encoding/binary"
	"testing"

	"github.com/mrjoshuak/go-openexr/half"
)

// BenchmarkDWACompressChunk times one DWA chunk of three half channels, which
// is the shape scripts/exrbench writes a whole image out of.
//
// It exists because the head-to-head against libOpenEXR found DWA encode to be
// the one codec here that loses badly to the C++ implementation even with the
// C++ side single-threaded, while ZIP encode wins by 3x on the same comparison.
// An asymmetry that large is a property of this codec's inner loops rather than
// of the language, and a benchmark is what makes it a number somebody can
// profile rather than an impression.
func BenchmarkDWACompressChunk(b *testing.B) {
	const w, h = 256, 32
	planes := make([]byte, w*h*2*3)
	for c := 0; c < 3; c++ {
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				v := 0.25 + 0.5*float32((x*7+y*3+c*11)%251)/251.0
				off := (c*w*h + y*w + x) * 2
				binary.LittleEndian.PutUint16(planes[off:], half.FromFloat32(v).Bits())
			}
		}
	}
	chans := []DwaChannel{
		{Name: "R", PixelType: DwaPixelTypeHalf, XSampling: 1, YSampling: 1},
		{Name: "G", PixelType: DwaPixelTypeHalf, XSampling: 1, YSampling: 1},
		{Name: "B", PixelType: DwaPixelTypeHalf, XSampling: 1, YSampling: 1},
	}

	b.SetBytes(int64(len(planes)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := DWACompress(planes, chans, 0, w-1, 0, h-1, 45); err != nil {
			b.Fatalf("DWACompress: %v", err)
		}
	}
}
