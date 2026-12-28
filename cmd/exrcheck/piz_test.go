package main

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/mrjoshuak/go-openexr/exr"
)

// exrcheck decodes each PIZ chunk to see whether it is sound, and to do that
// it has to tell the decoder how many 16-bit values the chunk holds. It used to
// say width x height x channels, which is right only when every channel is HALF
// and none is subsampled. Nobody noticed, because the Huffman decoder returned
// nil whether or not it had filled the buffer it was given. It returns an
// error now (issue 8), so the count has to be the true one.

// TestValidateFileAcceptsReferencePIZ runs exrcheck over PIZ files the OpenEXR
// reference implementation wrote, which are valid by definition. Before the
// count was made per channel, the FLOAT and UINT files and the two whose
// chunks are stored raw were reported INVALID.
func TestValidateFileAcceptsReferencePIZ(t *testing.T) {
	for _, name := range []string{
		"grad_half_piz",
		"grad_float_piz",
		"grad_uint_piz",
		"noise_half_piz",
		"noise_float_piz",
		"longcodes_half_piz",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join("..", "..", "exr", "testdata", "conformance", name+".exr")
			requireValid(t, path)
		})
	}
}

// TestValidateFileAcceptsSubsampledPIZ is PIZ with subsampled channels, where
// a channel has fewer columns than the image, fewer rows, or both, and the
// count has to be taken channel by channel.
//
// The files are the reference's, so they are valid by definition. This test
// used to write its own with this library and take the library's reading of
// them as its control, and for a ySampling above 1 both were wrong in the same
// way: the PIZ writer and reader each left a chunk's rows in the wrong order,
// the reading agreed with what was written, and the file was one no other
// reader would have read correctly. exrcheck counts values and never looks at
// their order, so its verdict was not affected, but a file of that kind is no
// evidence of what a valid one looks like.
//
// Each file is 60x42, two chunks with a last one of ten rows, and
// scripts/gen-conformance-testdata.sh refuses one with a chunk stored raw.
// With ySampling 3 the second chunk starts between two of the channel's rows,
// so its count is not the first chunk's scaled down. The multi-part file has
// that in its second part, beside UINT channels.
func TestValidateFileAcceptsSubsampledPIZ(t *testing.T) {
	for _, tc := range []struct {
		name string
		// The coarsest sampling any channel of the file has.
		xs, ys int32
	}{
		{"subsamp_2x1_piz", 2, 1},
		{"subsamp_1x2_piz", 1, 2},
		{"subsamp_2x2_piz", 2, 2},
		{"subsamp_2x3_piz", 2, 3},
		{"subsamp_mixed_2x2_piz", 2, 2},
		{"subsamp_multipart_piz", 2, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := conformancePath(tc.name)

			// The fixture has to be what its name says, or this proves
			// nothing about subsampling.
			_, f := openFixture(t, path)
			var xs, ys int32
			for part := 0; part < f.NumParts(); part++ {
				h := f.Header(part)
				if c := h.Compression(); c != exr.CompressionPIZ {
					t.Fatalf("%s part %d is %v, not PIZ", path, part, c)
				}
				for _, ch := range h.Channels().Channels() {
					xs, ys = max(xs, ch.XSampling), max(ys, ch.YSampling)
				}
			}
			if xs != tc.xs || ys != tc.ys {
				t.Fatalf("%s is sampled %dx%d at its coarsest, and this case is meant to be %dx%d", path, xs, ys, tc.xs, tc.ys)
			}

			requireValid(t, path)
		})
	}
}

// requireValid fails unless exrcheck decoded the file's chunks and found
// nothing wrong with them.
func requireValid(t *testing.T, path string) {
	t.Helper()
	res, err := validateFile(path, false)
	if err != nil {
		t.Fatalf("validateFile(%s): %v", path, err)
	}
	if !slices.Contains(res.Checks, "chunk data") {
		t.Fatalf("%s: the chunks were never checked; checks run: %v", path, res.Checks)
	}
	for _, issue := range res.Issues {
		if issue.Severity == "error" {
			t.Errorf("%s: %s", path, issue.Message)
		}
	}
}
