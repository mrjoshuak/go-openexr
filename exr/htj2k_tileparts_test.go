package exr

// Temporary, for as long as go-jpeg2000 is older than 1.6.0. See
// compression.ErrHTJ2KTileParts, and compression/htj2k_tileparts_test.go for
// what to do with the guard, these tests and the fixtures when it is updated.

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrjoshuak/go-openexr/compression"
)

// TestHTJ2KTilePartsReadIsAnError reads the two fixtures OpenEXR 3.5.5 wrote
// with divided tiles. This library used to return wrong pixels for them and no
// error. It must return the error and leave the caller's buffer alone.
func TestHTJ2KTilePartsReadIsAnError(t *testing.T) {
	saved := GetParallelConfig()
	defer SetParallelConfig(saved)

	for _, name := range []string{"grad_half_htj2k256", "grad_half_htj2k32"} {
		for _, workers := range []int{1, 4} {
			SetParallelConfig(ParallelConfig{NumWorkers: workers, GrainSize: 1})

			f, err := OpenFile(filepath.Join(conformanceDir, name+".exr"))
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
			for _, b := range buffers {
				for i := range b {
					b[i] = 0xA5
				}
			}
			r.SetFrameBuffer(fb)

			err = r.ReadPixels(int(dw.Min.Y), int(dw.Max.Y))
			if !errors.Is(err, compression.ErrHTJ2KTileParts) {
				t.Errorf("%s, %d workers: ReadPixels returned %v, want ErrHTJ2KTileParts", name, workers, err)
			}
			if len(buffers) != 4 {
				t.Fatalf("%s: %d channel buffers, want 4", name, len(buffers))
			}
			for ch, b := range buffers {
				if n := bytes.Count(b, []byte{0xA5}); n != len(b) {
					t.Errorf("%s, %d workers: channel %s: %d of %d bytes were written before the error",
						name, workers, ch, len(b)-n, len(b))
				}
			}

			if _, err := f.ReadRegion(0, dw); !errors.Is(err, compression.ErrHTJ2KTileParts) {
				t.Errorf("%s: ReadRegion returned %v, want ErrHTJ2KTileParts", name, err)
			}
		}
	}
}

// TestHTJ2KConstantColorTilePartsRead: OpenEXR 3.5 divides the tile of a
// constant-color chunk too, but every tile-part after the first holds only
// empty packets, so nothing is lost and the file must keep reading. The
// expected values are the fixture's definition: see
// scripts/gen-conformance-testdata.sh.
func TestHTJ2KConstantColorTilePartsRead(t *testing.T) {
	got, w, h := readAllChannels(t, filepath.Join(conformanceDir, "constant_half_htj2k32.exr"))
	for ch, want := range map[string]float64{"R": 0.5, "G": 0.25, "B": 0.125, "A": 1} {
		if len(got[ch]) != w*h || w*h != 64*40 {
			t.Fatalf("channel %s has %d samples of a %dx%d image, want 64x40", ch, len(got[ch]), w, h)
		}
		for i, v := range got[ch] {
			if v != want {
				t.Fatalf("channel %s sample %d is %v, want %v", ch, i, v, want)
			}
		}
	}
}
