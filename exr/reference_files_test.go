package exr

import (
	"bufio"
	"crypto/sha1"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// The .exr files directly under testdata/ are reference files: most are the
// OpenEXR project's own test images, byte for byte, and the rest were written
// by the reference's tools (scripts/gen-reference-testdata.sh). What the
// reference decodes from them is recorded beside them:
//
//   - reference_hashes.golden has its SHA-1 of the samples of every part it can
//     hash and whose codec is lossless, as oiiotool --hash prints it.
//   - comp_dwaa_v2.golden and comp_dwab_v2.golden have a crop of its decode of
//     the two DWA files, which are lossy.
//
// Three of these files used to be this library's own output, from before its
// codecs were right. Two of them no reader could decode, and the tests logged
// that as "may be expected". The third, tiled.exr, decoded without an error to
// noise, here and in the reference, and nothing looked at the samples.

const referenceHashesPath = "testdata/reference_hashes.golden"

// referencePart is one line of reference_hashes.golden.
type referencePart struct {
	channels []string // in the order their samples were hashed
	sha1     string
}

// loadReferenceHashes returns the reference's hashes, by file name and part.
func loadReferenceHashes(t *testing.T) map[string][]referencePart {
	t.Helper()

	f, err := os.Open(referenceHashesPath)
	if err != nil {
		t.Fatalf("open: %v; run scripts/gen-reference-testdata.sh", err)
	}
	defer f.Close()

	hashes := make(map[string][]referencePart)
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 4 || len(fields[3]) != 40 {
			t.Fatalf("%s: malformed line %q", referenceHashesPath, line)
		}
		name := fields[0]
		if part, err := strconv.Atoi(fields[1]); err != nil || part != len(hashes[name]) {
			t.Fatalf("%s: part out of order in %q", referenceHashesPath, line)
		}
		hashes[name] = append(hashes[name], referencePart{
			channels: strings.Split(fields[2], ","),
			sha1:     fields[3],
		})
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("read %s: %v", referenceHashesPath, err)
	}
	return hashes
}

// readFlatPart decodes every channel of one flat part in its own pixel type.
func readFlatPart(f *File, part int) (*FrameBuffer, error) {
	h := f.Header(part)
	fb, _, err := AllocateChannelsLimit(h.Channels(), h.DataWindow(), 0)
	if err != nil {
		return nil, err
	}
	if h.IsTiled() {
		r, err := NewTiledReaderPart(f, part)
		if err != nil {
			return nil, err
		}
		r.SetFrameBuffer(fb)
		return fb, r.ReadTiles(0, 0, r.NumTilesX()-1, r.NumTilesY()-1)
	}
	r, err := NewScanlineReaderPart(f, part)
	if err != nil {
		return nil, err
	}
	r.SetFrameBuffer(fb)
	dw := h.DataWindow()
	return fb, r.ReadPixels(int(dw.Min.Y), int(dw.Max.Y))
}

// hashSamples is the reference's hash of an image: the SHA-1 of its samples in
// their own types, little-endian, pixel by pixel, channels in the given order.
func hashSamples(t *testing.T, fb *FrameBuffer, dw Box2i, channels []string) string {
	t.Helper()

	slices := make([]*Slice, len(channels))
	for i, name := range channels {
		if slices[i] = fb.Get(name); slices[i] == nil {
			t.Fatalf("the reference reads a channel %q and the image decoded here has none", name)
		}
	}
	var buf []byte
	for y := int(dw.Min.Y); y <= int(dw.Max.Y); y++ {
		for x := int(dw.Min.X); x <= int(dw.Max.X); x++ {
			for _, s := range slices {
				switch s.Type {
				case PixelTypeHalf:
					buf = binary.LittleEndian.AppendUint16(buf, s.GetHalf(x, y).Bits())
				case PixelTypeFloat:
					buf = binary.LittleEndian.AppendUint32(buf, math.Float32bits(s.GetFloat32(x, y)))
				default:
					buf = binary.LittleEndian.AppendUint32(buf, s.GetUint32(x, y))
				}
			}
		}
	}
	sum := sha1.Sum(buf)
	return strings.ToUpper(hex.EncodeToString(sum[:]))
}

// requireReferenceSamples fails unless fb holds the samples the reference reads
// from the given part of testdata/name.
func requireReferenceSamples(t *testing.T, name string, part int, dw Box2i, fb *FrameBuffer) {
	t.Helper()

	parts := loadReferenceHashes(t)[name]
	if part >= len(parts) {
		t.Fatalf("%s has no entry for %s part %d", referenceHashesPath, name, part)
	}
	want := parts[part]
	if n := fb.Len(); n != len(want.channels) {
		t.Errorf("%s part %d: decoded %d channels, the reference reads %d", name, part, n, len(want.channels))
	}
	if have := hashSamples(t, fb, dw, want.channels); have != want.sha1 {
		t.Errorf("%s part %d: the samples decoded here hash to %s; the reference reads samples that hash to %s",
			name, part, have, want.sha1)
	}
}

// requireSameSamples fails at the first sample where two images with the same
// data window differ, which says where a codec went wrong when a hash cannot.
func requireSameSamples(t *testing.T, dw Box2i, channels *ChannelList, got, want *FrameBuffer) {
	t.Helper()

	for i := 0; i < channels.Len(); i++ {
		name := channels.At(i).Name
		g, w := got.Get(name), want.Get(name)
		if g == nil || w == nil {
			t.Fatalf("channel %s is not in both images", name)
		}
		for y := int(dw.Min.Y); y <= int(dw.Max.Y); y++ {
			for x := int(dw.Min.X); x <= int(dw.Max.X); x++ {
				if a, b := g.GetFloat32(x, y), w.GetFloat32(x, y); math.Float32bits(a) != math.Float32bits(b) {
					t.Fatalf("channel %s at (%d,%d) = %v, want %v", name, x, y, a, b)
				}
			}
		}
	}
}

// requireTiledGradient checks a region of testdata/tiled.exr against the image
// it was made from: R rises from 0 to 1 across its 60 columns and G down its 57
// rows. The slack is one step of a half just below 1.
func requireTiledGradient(t *testing.T, fb *FrameBuffer, x1, y1, x2, y2 int) {
	t.Helper()

	const step = 1.0 / 2048
	for y := y1; y <= y2; y++ {
		for x := x1; x <= x2; x++ {
			r, g := float64(fb.Get("R").GetFloat32(x, y)), float64(fb.Get("G").GetFloat32(x, y))
			wantR, wantG := float64(x)/59, float64(y)/56
			// Written so that a NaN fails.
			if !(math.Abs(r-wantR) <= step && math.Abs(g-wantG) <= step) {
				t.Fatalf("tiled.exr at (%d,%d): R, G = %v, %v, want %v, %v", x, y, r, g, wantR, wantG)
			}
		}
	}
}

// TestReadReferenceFiles decodes every part of every .exr directly under
// testdata/ and holds it to what the reference reads. A file added there
// without an expectation fails.
func TestReadReferenceFiles(t *testing.T) {
	hashes := loadReferenceHashes(t)

	// The files with no hash, and why.
	others := map[string]func(*testing.T, string, *File){
		// Both are B44 with chroma at ySampling 2. The reference decodes them
		// (exrmetrics rewrites them), but oiiotool does not take subsampled
		// channels, so there is no hash, and the B44 codec here does not lay
		// such rows out. It has to say so.
		"Flowers.exr":  requireSubsampledRefusal,
		"comp_b44.exr": requireSubsampledRefusal,
		// Lossy.
		"comp_dwaa_v2.exr": requireReferenceDwa,
		"comp_dwab_v2.exr": requireReferenceDwa,
		"11.deep.exr":      requireReferenceDeepCounts,
	}

	paths, err := filepath.Glob("testdata/*.exr")
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool)
	for _, path := range paths {
		name := filepath.Base(path)
		seen[name] = true
		t.Run(name, func(t *testing.T) {
			f, err := OpenFile(path)
			if err != nil {
				t.Fatalf("OpenFile: %v", err)
			}
			defer f.Close()

			if check, ok := others[name]; ok {
				check(t, name, f)
				return
			}
			parts, ok := hashes[name]
			if !ok {
				t.Fatalf("no expectation for this file; add it to scripts/gen-reference-testdata.sh")
			}
			if f.NumParts() != len(parts) {
				t.Fatalf("NumParts() = %d, the reference reads %d", f.NumParts(), len(parts))
			}
			for part := range parts {
				fb, err := readFlatPart(f, part)
				if err != nil {
					t.Errorf("part %d: %v", part, err)
					continue
				}
				requireReferenceSamples(t, name, part, f.Header(part).DataWindow(), fb)
			}
		})
	}
	for name := range hashes {
		if !seen[name] {
			t.Errorf("%s names %s, which is not in testdata", referenceHashesPath, name)
		}
	}
	for name := range others {
		if !seen[name] {
			t.Errorf("%s is not in testdata", name)
		}
	}
}

func requireSubsampledRefusal(t *testing.T, name string, f *File) {
	t.Helper()
	if _, err := readFlatPart(f, 0); !errors.Is(err, ErrSubsampledChannels) {
		t.Errorf("reading %s: got %v, want ErrSubsampledChannels", name, err)
	}
}

// requireReferenceDwa compares the 32x32 region of a DWA file that its golden
// covers, by the standard conformance_dwa_test.go sets for the codec.
func requireReferenceDwa(t *testing.T, name string, f *File) {
	t.Helper()

	// scripts/gen-reference-testdata.sh cuts the region at this offset.
	const x0, y0, size = 280, 240, 32

	fb, err := readFlatPart(f, 0)
	if err != nil {
		t.Fatalf("reading %s: %v", name, err)
	}
	golden := parseGolden(t, filepath.Join("testdata", strings.TrimSuffix(name, ".exr")+".golden"))
	got := make(map[string][]float64)
	for _, ch := range golden.channels {
		s := fb.Get(ch)
		if s == nil {
			t.Fatalf("%s: no channel %s", name, ch)
		}
		for y := y0; y < y0+size; y++ {
			for x := x0; x < x0+size; x++ {
				got[ch] = append(got[ch], float64(s.GetFloat32(x, y)))
			}
		}
	}
	compareToLossyGolden(t, name, got, golden)
}

// requireReferenceDeepCounts reads a deep file whole and compares how many
// samples it has with what the reference reports (oiiotool --stats). It does
// not compare their values.
func requireReferenceDeepCounts(t *testing.T, name string, f *File) {
	t.Helper()

	const wantTotal, wantMax = 6056, 2

	fb, err := readDeepScanlines(f)
	if err != nil {
		t.Fatalf("reading %s: %v", name, err)
	}
	if n := fb.TotalSampleCount(); n != wantTotal {
		t.Errorf("%s: %d samples, the reference reads %d", name, n, wantTotal)
	}
	if n := fb.MaxSamplesPerPixel(); n != wantMax {
		t.Errorf("%s: at most %d samples in a pixel, the reference reads %d", name, n, wantMax)
	}
}

// readDeepScanlines reads the sample counts and then the samples of a
// single-part deep scanline file.
func readDeepScanlines(f *File) (*DeepFrameBuffer, error) {
	r, err := NewDeepScanlineReader(f)
	if err != nil {
		return nil, err
	}
	h := f.Header(0)
	dw := h.DataWindow()
	w, ht := int(dw.Width()), int(dw.Height())
	fb := NewDeepFrameBuffer(w, ht)
	for i := 0; i < h.Channels().Len(); i++ {
		ch := h.Channels().At(i)
		fb.Insert(ch.Name, ch.Type)
	}
	r.SetFrameBuffer(fb)
	if err := r.ReadPixelSampleCounts(int(dw.Min.Y), int(dw.Max.Y)); err != nil {
		return nil, fmt.Errorf("sample counts: %w", err)
	}
	for y := 0; y < ht; y++ {
		for x := 0; x < w; x++ {
			fb.AllocateSamples(x, y)
		}
	}
	if err := r.ReadPixels(int(dw.Min.Y), int(dw.Max.Y)); err != nil {
		return nil, fmt.Errorf("samples: %w", err)
	}
	return fb, nil
}
