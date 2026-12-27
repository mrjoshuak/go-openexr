package main

import (
	"bytes"
	"fmt"
	"os"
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

// TestValidateFileAcceptsSubsampledPIZ is the case the reference corpus has no
// file for: PIZ with subsampled channels. The files are written here, and the
// control is that the library's own reader returns every sample it was given
// before exrcheck is asked for its verdict.
//
// 64x40 is two chunks, the second a partial one of eight rows.
func TestValidateFileAcceptsSubsampledPIZ(t *testing.T) {
	const w, h = 64, 40
	for _, s := range []struct{ xs, ys int32 }{{2, 1}, {2, 2}} {
		t.Run(fmt.Sprintf("%dx%d", s.xs, s.ys), func(t *testing.T) {
			sampling := map[string][2]int{
				"Y":  {1, 1},
				"BY": {int(s.xs), int(s.ys)},
				"RY": {int(s.xs), int(s.ys)},
			}
			val := func(ch string, x, y int) float32 {
				return float32(len(ch))*500 + float32(x/4)*10 + float32(y/4)
			}

			hdr := exr.NewScanlineHeader(w, h)
			hdr.SetCompression(exr.CompressionPIZ)
			cl := exr.NewChannelList()
			cl.Add(exr.Channel{Name: "Y", Type: exr.PixelTypeHalf, XSampling: 1, YSampling: 1})
			cl.Add(exr.Channel{Name: "BY", Type: exr.PixelTypeHalf, XSampling: s.xs, YSampling: s.ys})
			cl.Add(exr.Channel{Name: "RY", Type: exr.PixelTypeHalf, XSampling: s.xs, YSampling: s.ys})
			hdr.SetChannels(cl)

			path := filepath.Join(t.TempDir(), "subsampled_piz.exr")
			out, err := os.Create(path)
			if err != nil {
				t.Fatal(err)
			}
			wr, err := exr.NewScanlineWriter(out, hdr)
			if err != nil {
				t.Fatal(err)
			}
			fb, _ := exr.AllocateChannels(hdr.Channels(), hdr.DataWindow())
			for ch, ss := range sampling {
				sl := fb.Get(ch)
				for y := 0; y < h; y += ss[1] {
					for x := 0; x < w; x += ss[0] {
						sl.SetFloat32(x, y, val(ch, x, y))
					}
				}
			}
			wr.SetFrameBuffer(fb)
			if err := wr.WritePixels(0, h-1); err != nil {
				t.Fatal(err)
			}
			if err := wr.Close(); err != nil {
				t.Fatal(err)
			}
			if err := out.Close(); err != nil {
				t.Fatal(err)
			}

			// The control: the reader gets every sample back.
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			in, err := exr.Open(bytes.NewReader(raw), int64(len(raw)))
			if err != nil {
				t.Fatal(err)
			}
			rd, err := exr.NewScanlineReader(in)
			if err != nil {
				t.Fatal(err)
			}
			rfb, _ := exr.AllocateChannels(in.Header(0).Channels(), in.Header(0).DataWindow())
			rd.SetFrameBuffer(rfb)
			if err := rd.ReadPixels(0, h-1); err != nil {
				t.Fatalf("control: ReadPixels: %v", err)
			}
			for ch, ss := range sampling {
				sl := rfb.Get(ch)
				for y := 0; y < h; y += ss[1] {
					for x := 0; x < w; x += ss[0] {
						if got, want := sl.GetFloat32(x, y), val(ch, x, y); got != want {
							t.Fatalf("control: %s(%d,%d) reads back as %v, want %v", ch, x, y, got, want)
						}
					}
				}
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
