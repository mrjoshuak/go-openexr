package main

import (
	"testing"

	"github.com/mrjoshuak/go-openexr/exr"
)

// TestPreviewSamplingGridMatchesTheReference pins which source pixels the
// preview is built from.
//
// The reference samples at int(x*fx+0.5) with fx = (w-1)/(previewWidth-1), so
// preview pixel 0 lands on source pixel 0 and the last preview pixel lands on
// the last source pixel. Dividing by the counts instead of the intervals —
// w/previewWidth — shifts every sample and stops short of the right and bottom
// edges.
//
// This test exists because the tone-curve test cannot see any of that. Both
// mappings produce identical output on a constant image, which is what the
// tone-curve fixtures are, and that blind spot is not hypothetical: this tool
// box-filtered where the reference point-samples and passed a gate built
// entirely from flat fixtures. On noise the two differ on 476 of 660 bytes.
//
// The fixture here is a horizontal ramp whose value equals the column index,
// so a preview byte identifies exactly which column it came from and the
// assertion is about sample positions rather than about colour.
func TestPreviewSamplingGridMatchesTheReference(t *testing.T) {
	const srcW, srcH = 17, 1
	fb := &exr.RGBAFrameBuffer{
		Width: srcW, Height: srcH,
		R: make([]float32, srcW*srcH),
		G: make([]float32, srcW*srcH),
		B: make([]float32, srcW*srcH),
		A: make([]float32, srcW*srcH),
	}
	for x := 0; x < srcW; x++ {
		fb.R[x], fb.G[x], fb.B[x], fb.A[x] = float32(x), float32(x), float32(x), 1
	}

	// Five preview columns across seventeen source columns: the endpoints must
	// be 0 and 16, and the interior must be evenly spaced between them.
	pv := buildPreview(fb, 5)
	if pv.Width != 5 {
		t.Fatalf("preview is %d wide, want 5", pv.Width)
	}

	// fx = 16/4 = 4, so columns 0, 4, 8, 12, 16.
	want := []int{0, 4, 8, 12, 16}
	for i, col := range want {
		// The ramp stores the column index directly as the linear sample, and
		// buildPreview tone-maps it, so compare against the tone-mapped value
		// of the column we expect to have been sampled.
		expect := gammaByte(float64(col))
		got := pv.Pixels[i*4]
		if got != expect {
			t.Errorf("preview column %d holds %d, which is not source column %d (%d); "+
				"the endpoint mapping is (w-1)/(previewWidth-1), not w/previewWidth",
				i, got, col, expect)
		}
	}
}
