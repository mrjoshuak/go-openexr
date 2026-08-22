package exr

import (
	"bytes"
	"image"
	"testing"

	"github.com/mrjoshuak/go-openexr/half"
)

// TestTiledRGBAWriterRoundTrips writes a tiled RGBA file and reads it back
// through the ordinary tiled reader, not through a matching convenience call.
//
// A convenience writer checked only by a convenience reader is the
// self-referential shape this repository has spent a lot of releases removing:
// the pair can agree on a layout no other reader uses. So the file is opened as
// an ordinary tiled part and its channels read by name, and the gate hands the
// same file to libOpenEXR.
func TestTiledRGBAWriterRoundTrips(t *testing.T) {
	const w, h, tile = 40, 24, 16

	img := NewRGBAImage(image.Rect(0, 0, w, h))
	want := func(x, y int) (float32, float32, float32, float32) {
		return float32(x) / 64, float32(y) / 64, float32(x+y) / 128, 1.0
	}
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			r, g, b, a := want(x, y)
			img.SetRGBA(x, y, r, g, b, a)
		}
	}

	ws := &acesWriteSeeker{buf: new(bytes.Buffer)}
	out, err := NewTiledRGBAOutputFile(ws, w, h, tile, tile, false)
	if err != nil {
		t.Fatalf("NewTiledRGBAOutputFile: %v", err)
	}
	out.Header().SetCompression(CompressionZIP)
	if err := out.WriteRGBA(img); err != nil {
		t.Fatalf("WriteRGBA: %v", err)
	}
	raw := ws.buf.Bytes()

	f, err := Open(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if !f.Header(0).IsTiled() {
		t.Fatal("the writer produced a file that is not tiled")
	}

	fb, _ := AllocateChannels(f.Header(0).Channels(), f.Header(0).DataWindow())
	tr, err := NewTiledReader(f)
	if err != nil {
		t.Fatalf("NewTiledReader: %v", err)
	}
	tr.SetFrameBuffer(fb)
	nx, ny := (w+tile-1)/tile, (h+tile-1)/tile
	if err := tr.ReadTiles(0, 0, nx-1, ny-1); err != nil {
		t.Fatalf("ReadTiles: %v", err)
	}

	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			wr, wg, wb, wa := want(x, y)
			gotR := fb.Get("R").GetFloat32(x, y)
			gotG := fb.Get("G").GetFloat32(x, y)
			gotB := fb.Get("B").GetFloat32(x, y)
			gotA := fb.Get("A").GetFloat32(x, y)
			// Half precision: the fixture values are exact halves only by
			// accident, so compare at half resolution.
			eq := func(a, b float32) bool {
				return half.FromFloat32(a).Bits() == half.FromFloat32(b).Bits()
			}
			if !eq(gotR, wr) || !eq(gotG, wg) || !eq(gotB, wb) || !eq(gotA, wa) {
				t.Fatalf("pixel (%d,%d) = (%v,%v,%v,%v), want (%v,%v,%v,%v)",
					x, y, gotR, gotG, gotB, gotA, wr, wg, wb, wa)
			}
		}
	}
}

// TestTiledRGBAWriterBuildsAPyramid checks the mipmap path: every level exists,
// has the size the format says it should, and holds the box-filtered average
// rather than a copy or a decimation.
//
// The averaging check is the load-bearing one. A pyramid whose levels were
// point-sampled would pass every structural assertion — right level count,
// right dimensions, readable tiles — and be useless for the thing a pyramid is
// for, which is that a reduced level looks like the image rather than like
// every second pixel of it.
func TestTiledRGBAWriterBuildsAPyramid(t *testing.T) {
	const w, h, tile = 32, 32, 8

	img := NewRGBAImage(image.Rect(0, 0, w, h))
	// A checkerboard: point sampling gives 0 or 1, averaging gives 0.5. No
	// structural check can tell those apart, and this one cannot miss it.
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			v := float32((x + y) % 2)
			img.SetRGBA(x, y, v, v, v, 1)
		}
	}

	ws := &acesWriteSeeker{buf: new(bytes.Buffer)}
	out, err := NewTiledRGBAOutputFile(ws, w, h, tile, tile, true)
	if err != nil {
		t.Fatalf("NewTiledRGBAOutputFile: %v", err)
	}
	if err := out.WriteRGBA(img); err != nil {
		t.Fatalf("WriteRGBA: %v", err)
	}
	raw := ws.buf.Bytes()

	f, err := Open(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	hdr := f.Header(0)
	if got := hdr.NumXLevels(); got != 6 {
		t.Fatalf("a 32x32 mipmap has 6 levels, header says %d", got)
	}

	// Level 1 of a checkerboard is uniform 0.5 under a box filter.
	region := Box2i{Min: V2i{X: 0, Y: 0}, Max: V2i{X: 15, Y: 15}}
	rs, err := f.ReadRegionLevel(0, region, 1, 1)
	if err != nil {
		t.Fatalf("ReadRegionLevel(1,1): %v", err)
	}
	plane := rs.Planes["R"]
	for i, v := range plane {
		if v != 0.5 {
			t.Fatalf("level 1 sample %d is %v, want 0.5; a checkerboard averages "+
				"to 0.5 under a box filter and point-samples to 0 or 1, so this "+
				"level was decimated rather than filtered", i, v)
		}
	}

	// And the smallest level exists and is 1x1.
	if got := hdr.LevelWidth(5); got != 1 {
		t.Errorf("level 5 is %d wide, want 1", got)
	}
	small, err := f.ReadRegionLevel(0, Box2i{Min: V2i{X: 0, Y: 0}, Max: V2i{X: 0, Y: 0}}, 5, 5)
	if err != nil {
		t.Fatalf("ReadRegionLevel(5,5): %v", err)
	}
	if got := small.Planes["R"][0]; got != 0.5 {
		t.Errorf("the 1x1 level holds %v, want 0.5", got)
	}
}
