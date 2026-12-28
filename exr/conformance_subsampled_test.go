package exr

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/mrjoshuak/go-openexr/compression"
)

// PIZ with channels that hold fewer rows than the image has.
//
// A channel with ySampling 2 has a row only where y is a multiple of 2, and a
// scanline in the file holds that channel only on those rows. PIZ compresses a
// chunk a channel at a time, so the rows are regrouped on the way in and on the
// way out, and the two functions that do it gave every channel a row on every
// scanline. With a subsampled channel the chunk was shorter than they expected,
// and each then returned its input as it stood. The reader passed bytes in
// channel order on as if they were in scanline order, and the writer did the
// reverse. Flowers.exr rewritten as PIZ by the reference came back with
// 527,601 of its 575,456 luminance samples wrong, the file this library wrote
// from the same samples was read by the reference with 527,607 wrong, and
// neither call returned an error. The two mistakes cancel, so a round trip
// through this library agreed with itself.
//
// The fixtures are the reference's own PIZ, written by exrmetrics from a
// source scripts/subsampsrc.py lays out byte by byte. The expected samples are
// the reference's too: each .sha256 file is the SHA-256 of what
// scripts/exrpartdump, built against libOpenEXR, prints for a part, one
// "<channel> <x> <y> <value>" line per sample in the channel's own
// coordinates. scripts/gen-conformance-testdata.sh writes both and refuses a
// fixture with a chunk stored raw.
//
// The content is also a pattern, which is what lets a failure say how many
// samples are wrong where a hash can only say that some are. The channel
// sorted i-th holds 150*i + 5*(x-minX) + (y-minY) at image pixel (x, y), above
// 1024 in a HALF channel and above 25600 in a UINT one. The generator requires
// the reference to read exactly that before it writes the hash.

// subsampledFixtures are the single-part fixtures. All are 60x42, two PIZ
// chunks with a last one of ten rows.
var subsampledFixtures = []struct {
	name string
	// ySampling is the largest any channel has. It is checked against the
	// file: the fixture has to be the case its name says or it proves nothing.
	ySampling int32
}{
	{"subsamp_2x2_piz", 2},
	{"subsamp_1x2_piz", 2},
	// No rows are missing at 2x1. The defect never touched it; it is here so
	// that a fix which breaks the case that worked is seen.
	{"subsamp_2x1_piz", 1},
	// With ySampling 3 the second chunk starts between two of the channel's
	// rows. The format does not allow that at 2: a data window starts on a
	// multiple of every channel's sampling and chunks are 32 rows.
	{"subsamp_2x3_piz", 3},
	// Two UINT channels beside the HALF ones, so the rows are not all one width.
	{"subsamp_mixed_2x2_piz", 2},
}

// subsampledPart is one part of a .sha256 golden: the lines exrpartdump prints
// to describe the part, and the hash of the lines it prints for the samples.
type subsampledPart struct {
	part     int
	window   Box2i
	channels []subsampledPlane
	samples  int
	sum      string
}

// subsampledPlane is one "# channel" line: a channel's sampling and the size
// of the plane the reference read it into.
type subsampledPlane struct {
	name   string
	xs, ys int
	w, h   int
}

// parseSubsampledGolden reads a .sha256 file written by
// scripts/gen-conformance-testdata.sh.
func parseSubsampledGolden(t *testing.T, path string) []subsampledPart {
	t.Helper()

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("missing %s; run scripts/gen-conformance-testdata.sh", path)
	}
	defer f.Close()

	var parts []subsampledPart
	var cur *subsampledPart
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		var p subsampledPart
		var pl subsampledPlane
		var x0, y0, x1, y1 int32
		switch {
		case scanned(line, "part %d", &p.part):
			parts = append(parts, p)
			cur = &parts[len(parts)-1]
		case cur == nil:
			t.Fatalf("%s: %q comes before any part", path, line)
		case scanned(line, "# window %d %d %d %d", &x0, &y0, &x1, &y1):
			cur.window = Box2i{Min: V2i{X: x0, Y: y0}, Max: V2i{X: x1, Y: y1}}
		case scanned(line, "# channel %s %d %d %d %d", &pl.name, &pl.xs, &pl.ys, &pl.w, &pl.h):
			cur.channels = append(cur.channels, pl)
		case scanned(line, "samples %d", &cur.samples):
		case scanned(line, "sha256 %s", &cur.sum):
		default:
			t.Fatalf("%s: cannot read %q", path, line)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	for _, p := range parts {
		if len(p.channels) == 0 || p.samples == 0 || len(p.sum) != 64 {
			t.Fatalf("%s: part %d wants channels, a sample count and a SHA-256, has %+v", path, p.part, p)
		}
	}
	if len(parts) == 0 {
		t.Fatalf("%s: no parts", path)
	}
	return parts
}

// scanned reports whether line is exactly what format describes.
func scanned(line, format string, args ...any) bool {
	n, err := fmt.Sscanf(line, format, args...)
	return err == nil && n == len(args)
}

// subsampledValue returns the sample at image pixel (x, y) as the reference's
// transcript states it. exrpartdump reads every channel as FLOAT, so a UINT
// arrives converted; the fixtures keep theirs far below where that rounds.
func subsampledValue(fb *FrameBuffer, ch Channel, x, y int) float64 {
	s := fb.Get(ch.Name)
	if ch.Type == PixelTypeUint {
		return float64(float32(s.GetUint32(x, y)))
	}
	return float64(s.GetFloat32(x, y))
}

// subsampledPattern returns what the fixtures hold at image pixel (x, y) of
// the channel sorted ci-th, for a data window whose corner is min.
func subsampledPattern(ci int, ch Channel, min V2i, x, y int) float64 {
	code := 150*ci + 5*(x-int(min.X)) + (y - int(min.Y))
	if ch.Type == PixelTypeUint {
		return float64(25600 + code)
	}
	return float64(1024 + code)
}

// checkSubsampledPart compares one part, as a reader of this library filled
// fb from it, with the reference's reading of the same part.
func checkSubsampledPart(t *testing.T, label string, h *Header, fb *FrameBuffer, want subsampledPart) {
	t.Helper()

	// The header first: the transcript's coordinates mean nothing if the two
	// readers disagree about the window or about which channels are subsampled.
	dw := h.DataWindow()
	if dw != want.window {
		t.Fatalf("%s: data window %v, the reference has %v", label, dw, want.window)
	}
	channels := h.Channels().SortedByName()
	if len(channels) != len(want.channels) {
		t.Fatalf("%s: %d channels, the reference has %d", label, len(channels), len(want.channels))
	}

	var transcript bytes.Buffer
	total := 0
	for ci, ch := range channels {
		pl := want.channels[ci]
		if ch.Name != pl.name || int(ch.XSampling) != pl.xs || int(ch.YSampling) != pl.ys {
			t.Fatalf("%s: channel %d is %s sampled %dx%d, the reference has %s sampled %dx%d",
				label, ci, ch.Name, ch.XSampling, ch.YSampling, pl.name, pl.xs, pl.ys)
		}
		wrong, first := 0, ""
		for row := 0; row < pl.h; row++ {
			for col := 0; col < pl.w; col++ {
				x, y := int(dw.Min.X)+col*pl.xs, int(dw.Min.Y)+row*pl.ys
				got := subsampledValue(fb, ch, x, y)
				fmt.Fprintf(&transcript, "%s %d %d %.9g\n", ch.Name, col, row, got)
				if pattern := subsampledPattern(ci, ch, dw.Min, x, y); got != pattern {
					wrong++
					if first == "" {
						first = fmt.Sprintf("(%d,%d) is %v, want %v", x, y, got, pattern)
					}
				}
			}
		}
		total += pl.w * pl.h
		if wrong > 0 {
			t.Errorf("%s: %d of %d samples of %s differ from the pattern (first: %s)",
				label, wrong, pl.w*pl.h, ch.Name, first)
		}
	}

	if total != want.samples {
		t.Errorf("%s: %d samples, the reference read %d", label, total, want.samples)
	}
	sum := sha256.Sum256(transcript.Bytes())
	if have := hex.EncodeToString(sum[:]); have != want.sum {
		t.Errorf("%s: the %d samples decoded here hash to %s; the reference reads samples that hash to %s",
			label, total, have, want.sum)
	}
}

// requireCompressedPIZ fails unless every chunk of the part is PIZ and smaller
// than its samples. A chunk that is not was stored raw, and reading it says
// nothing about the codec.
func requireCompressedPIZ(t *testing.T, label string, f *File, part int) {
	t.Helper()

	r, err := NewScanlineReaderPart(f, part)
	if err != nil {
		t.Fatalf("%s: NewScanlineReaderPart: %v", label, err)
	}
	if c := r.Header().Compression(); c != CompressionPIZ {
		t.Fatalf("%s: compression is %v, not PIZ", label, c)
	}
	dw := r.DataWindow()
	chunks := len(f.Offsets(part))
	if chunks < 2 {
		t.Fatalf("%s: %d chunks; the fixture is meant to span more than one", label, chunks)
	}
	for i := 0; i < chunks; i++ {
		y, data, err := f.ReadChunk(part, i)
		if err != nil {
			t.Fatalf("%s: ReadChunk(%d): %v", label, i, err)
		}
		lines := min(32, int(dw.Max.Y)-int(y)+1)
		if raw := r.calculateChunkSizeAt(int(y), lines); len(data) >= raw {
			t.Fatalf("%s: the chunk at row %d is %d bytes and its samples are %d: it was stored raw and PIZ never runs",
				label, y, len(data), raw)
		}
	}
}

// readSubsampledPart reads every row of a part into a frame buffer that has a
// plane of each channel's own size.
func readSubsampledPart(t *testing.T, label string, r *ScanlineReader) *FrameBuffer {
	t.Helper()

	dw := r.DataWindow()
	fb, _ := AllocateChannels(r.Header().Channels(), dw)
	r.SetFrameBuffer(fb)
	if err := r.ReadPixels(int(dw.Min.Y), int(dw.Max.Y)); err != nil {
		t.Fatalf("%s: ReadPixels: %v", label, err)
	}
	return fb
}

// TestConformancePizDecodesSubsampledChannels reads PIZ files the reference
// wrote with vertically subsampled channels, and requires the samples the
// reference reads from them.
func TestConformancePizDecodesSubsampledChannels(t *testing.T) {
	for _, fx := range subsampledFixtures {
		t.Run(fx.name, func(t *testing.T) {
			path := filepath.Join(conformanceDir, fx.name+".exr")
			golden := parseSubsampledGolden(t, filepath.Join(conformanceDir, fx.name+".sha256"))
			if len(golden) != 1 {
				t.Fatalf("%s: the golden has %d parts, want 1", path, len(golden))
			}

			f, err := OpenFile(path)
			if err != nil {
				t.Fatalf("OpenFile(%s): %v", path, err)
			}
			defer f.Close()
			requireCompressedPIZ(t, path, f, 0)

			r, err := NewScanlineReader(f)
			if err != nil {
				t.Fatalf("NewScanlineReader(%s): %v", path, err)
			}
			var deepest int32
			for _, ch := range r.Header().Channels().Channels() {
				if ch.YSampling > deepest {
					deepest = ch.YSampling
				}
			}
			if deepest != fx.ySampling {
				t.Fatalf("%s: the largest ySampling is %d, and this case is meant to be %d", path, deepest, fx.ySampling)
			}

			checkSubsampledPart(t, path, r.Header(), readSubsampledPart(t, path, r), golden[0])
		})
	}
}

// TestConformancePizDecodesSubsampledMultiPart is the same for a multi-part
// file, read the way a multi-part file is: each part through
// MultiPartInputFile. The two parts differ in data window, in sampling and in
// channel list, so a reader that took one part's layout for the other's cannot
// pass. Part 1 has ySampling 3 and UINT channels.
func TestConformancePizDecodesSubsampledMultiPart(t *testing.T) {
	const name = "subsamp_multipart_piz"
	path := filepath.Join(conformanceDir, name+".exr")
	golden := parseSubsampledGolden(t, filepath.Join(conformanceDir, name+".sha256"))

	f, err := OpenFile(path)
	if err != nil {
		t.Fatalf("OpenFile(%s): %v", path, err)
	}
	defer f.Close()
	mp := NewMultiPartInputFile(f)
	if !mp.IsMultiPart() || mp.NumParts() != len(golden) || len(golden) < 2 {
		t.Fatalf("%s: %d parts and the golden has %d; this case needs a multi-part file", path, mp.NumParts(), len(golden))
	}

	for _, want := range golden {
		label := fmt.Sprintf("%s part %d", path, want.part)
		requireCompressedPIZ(t, label, f, want.part)
		r, err := mp.ScanlineReader(want.part)
		if err != nil {
			t.Fatalf("%s: ScanlineReader: %v", label, err)
		}
		checkSubsampledPart(t, label, r.Header(), readSubsampledPart(t, label, r), want)
	}
}

// subsampledChunk lays the pattern out as the bytes of one chunk, rows y0 to
// y1 of a part whose data window is dw, and returns PIZ's description of each
// channel in it. It is the file layout written out directly and shares nothing
// with the readers and writers: a channel has a row where y is a multiple of
// its ySampling, and a sample in that row where x is a multiple of its
// xSampling.
//
// byScanline gives the order a chunk's samples have in the file, scanline
// after scanline with the channels inside each. Without it the order is the
// one PIZ compresses, channel after channel with each channel's rows together.
func subsampledChunk(channels []Channel, dw Box2i, y0, y1 int, byScanline bool) ([]byte, []compression.PIZChannel) {
	row := func(dst []byte, ci, y int) []byte {
		ch := channels[ci]
		for x := int(dw.Min.X); x <= int(dw.Max.X); x++ {
			if x%int(ch.XSampling) != 0 {
				continue
			}
			v := uint32(subsampledPattern(ci, ch, dw.Min, x, y))
			if ch.Type == PixelTypeUint {
				dst = append(dst, byte(v), byte(v>>8), byte(v>>16), byte(v>>24))
				continue
			}
			// A HALF holding the integer v, for v from 1024 to 2047, is the
			// bit pattern 0x6400 + (v - 1024).
			bits := 0x6400 + v - 1024
			dst = append(dst, byte(bits), byte(bits>>8))
		}
		return dst
	}

	piz := make([]compression.PIZChannel, len(channels))
	for ci, ch := range channels {
		piz[ci].Size = ch.Type.Size() / 2
		for x := int(dw.Min.X); x <= int(dw.Max.X); x++ {
			if x%int(ch.XSampling) == 0 {
				piz[ci].NX++
			}
		}
		for y := y0; y <= y1; y++ {
			if y%int(ch.YSampling) == 0 {
				piz[ci].NY++
			}
		}
	}

	var out []byte
	if byScanline {
		for y := y0; y <= y1; y++ {
			for ci, ch := range channels {
				if y%int(ch.YSampling) == 0 {
					out = row(out, ci, y)
				}
			}
		}
		return out, piz
	}
	for ci, ch := range channels {
		for y := y0; y <= y1; y++ {
			if y%int(ch.YSampling) == 0 {
				out = row(out, ci, y)
			}
		}
	}
	return out, piz
}

// requirePIZChunkHoldsPattern decodes one PIZ chunk with the codec alone, so
// that neither function that regroups rows is involved, and requires the
// pattern in the order PIZ compresses it.
func requirePIZChunkHoldsPattern(t *testing.T, label string, chunk []byte, channels []Channel, dw Box2i, y0, y1 int) {
	t.Helper()

	want, piz := subsampledChunk(channels, dw, y0, y1, false)
	if len(chunk) >= len(want) {
		t.Fatalf("%s: the chunk is %d bytes and its samples are %d: it was stored raw and PIZ never ran",
			label, len(chunk), len(want))
	}
	got, err := compression.PIZDecompressBytesChannels(chunk, piz)
	if err != nil {
		t.Fatalf("%s: PIZDecompressBytesChannels: %v", label, err)
	}
	if bytes.Equal(got, want) {
		return
	}
	wrong := 0
	for i := range want {
		if i >= len(got) || got[i] != want[i] {
			wrong++
		}
	}
	t.Errorf("%s: PIZ was given %d bytes of which %d are not the pattern channel by channel (%d bytes wanted)",
		label, len(got), wrong, len(want))
}

// TestPizWritesSubsampledChannels writes the pattern as PIZ with the layout of
// each fixture and checks what PIZ was given.
//
// The real anchor for the write side is the gate. A Go test cannot ask the
// reference to read a file, and scripts/validate.sh can: its subsampled
// section writes this pattern in every codec and has libOpenEXR read each
// file. PIZ output cannot be compared with the fixture's bytes either, since
// this encoder and the reference's choose different Huffman codes for the same
// samples and both are valid.
//
// What is checked here is two things short of that. Each chunk written is
// decoded with the PIZ codec alone and must hold the pattern channel after
// channel, each channel's rows together, which is what PIZ compresses and
// what the writer got wrong. And the file is read back through ScanlineReader,
// which TestConformancePizDecodesSubsampledChannels pins to the reference, and
// must give the reference's reading of the fixture with the same layout.
func TestPizWritesSubsampledChannels(t *testing.T) {
	for _, fx := range subsampledFixtures {
		t.Run(fx.name, func(t *testing.T) {
			path := filepath.Join(conformanceDir, fx.name+".exr")
			golden := parseSubsampledGolden(t, filepath.Join(conformanceDir, fx.name+".sha256"))
			f, err := OpenFile(path)
			if err != nil {
				t.Fatalf("OpenFile(%s): %v", path, err)
			}
			defer f.Close()
			src := f.Header(0)
			dw := src.DataWindow()
			channels := src.Channels().SortedByName()

			// The samples come from the pattern, not from a read of the fixture.
			fb, _ := AllocateChannels(src.Channels(), dw)
			for ci, ch := range channels {
				s := fb.Get(ch.Name)
				for y := int(dw.Min.Y); y <= int(dw.Max.Y); y += int(ch.YSampling) {
					for x := int(dw.Min.X); x <= int(dw.Max.X); x += int(ch.XSampling) {
						v := subsampledPattern(ci, ch, dw.Min, x, y)
						if ch.Type == PixelTypeUint {
							s.SetUint32(x, y, uint32(v))
							continue
						}
						s.SetFloat32(x, y, float32(v))
					}
				}
			}

			h := NewScanlineHeader(int(dw.Width()), int(dw.Height()))
			h.SetDataWindow(dw)
			h.SetDisplayWindow(src.DisplayWindow())
			h.SetCompression(CompressionPIZ)
			h.SetChannels(src.Channels())
			ws := newMemWriteSeeker()
			w, err := NewScanlineWriter(ws, h)
			if err != nil {
				t.Fatalf("NewScanlineWriter: %v", err)
			}
			w.SetFrameBuffer(fb)
			if err := w.WritePixels(int(dw.Min.Y), int(dw.Max.Y)); err != nil {
				t.Fatalf("WritePixels: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			out, err := OpenReader(bytes.NewReader(ws.Bytes()), int64(len(ws.Bytes())))
			if err != nil {
				t.Fatalf("OpenReader(written file): %v", err)
			}

			chunks := len(out.Offsets(0))
			if chunks < 2 {
				t.Fatalf("wrote %d chunks; this layout is meant to span more than one", chunks)
			}
			for i := 0; i < chunks; i++ {
				y, chunk, err := out.ReadChunk(0, i)
				if err != nil {
					t.Fatalf("written file: ReadChunk(%d): %v", i, err)
				}
				y1 := min(int(y)+31, int(dw.Max.Y))
				requirePIZChunkHoldsPattern(t, fmt.Sprintf("chunk at row %d", y), chunk, channels, dw, int(y), y1)
			}

			r, err := NewScanlineReader(out)
			if err != nil {
				t.Fatalf("NewScanlineReader(written file): %v", err)
			}
			checkSubsampledPart(t, "written file", r.Header(), readSubsampledPart(t, "written file", r), golden[0])
		})
	}
}

// TestMultiPartPizChunkHoldsSubsampledRows covers the multi-part writer's PIZ
// path, compressChunkData, which told PIZ every channel had a row on every
// scanline of the chunk.
//
// No file this library wrote shows it: NewMultiPartWriter refuses a scanline
// part with a ySampling above 1 (TestMultiPartRefusesYSubsampling), so the
// path was never reached with one. The function is called here directly, with
// the chunks of a 2x3 part with UINT channels laid out as the file has them,
// so that it is right before that refusal is ever lifted. The second chunk
// starts between two of the subsampled channels' rows.
func TestMultiPartPizChunkHoldsSubsampledRows(t *testing.T) {
	dw := Box2i{Min: V2i{X: 6, Y: -12}, Max: V2i{X: 65, Y: 29}}
	cl := NewChannelList()
	cl.Add(Channel{Name: "Y", Type: PixelTypeHalf, XSampling: 1, YSampling: 1})
	cl.Add(Channel{Name: "BY", Type: PixelTypeHalf, XSampling: 2, YSampling: 3})
	cl.Add(Channel{Name: "RY", Type: PixelTypeHalf, XSampling: 2, YSampling: 3})
	cl.Add(Channel{Name: "ID", Type: PixelTypeUint, XSampling: 1, YSampling: 1})
	cl.Add(Channel{Name: "ZS", Type: PixelTypeUint, XSampling: 2, YSampling: 3})
	channels := cl.SortedByName()

	for y0 := int(dw.Min.Y); y0 <= int(dw.Max.Y); y0 += 32 {
		y1 := min(y0+31, int(dw.Max.Y))
		raw, _ := subsampledChunk(channels, dw, y0, y1, true)
		chunk, err := compressChunkData(raw, int(dw.Min.X), y0, int(dw.Width()), y1-y0+1, cl, CompressionPIZ)
		if err != nil {
			t.Fatalf("compressChunkData(rows %d to %d): %v", y0, y1, err)
		}
		requirePIZChunkHoldsPattern(t, fmt.Sprintf("chunk at row %d", y0), chunk, channels, dw, y0, y1)
	}
}

// TestPizRearrangeWalksSampledRows is the two functions on a chunk small
// enough to write out by hand: four scanlines, four pixels wide, with a
// channel that has two columns and a row only where y is even.
func TestPizRearrangeWalksSampledRows(t *testing.T) {
	channels := []Channel{
		{Name: "BY", Type: PixelTypeHalf, XSampling: 2, YSampling: 2},
		{Name: "Y", Type: PixelTypeHalf, XSampling: 1, YSampling: 1},
	}
	// by and y are one row of each channel: the first byte of every sample
	// names the channel and the row, the second the column.
	by := func(row byte) []byte { return []byte{0xB0 + row, 0, 0xB0 + row, 1} }
	y := func(row byte) []byte { return []byte{0xA0 + row, 0, 0xA0 + row, 1, 0xA0 + row, 2, 0xA0 + row, 3} }
	join := func(rows ...[]byte) []byte { return bytes.Join(rows, nil) }

	for _, tc := range []struct {
		name       string
		startY     int
		contiguous []byte
		scanline   []byte
	}{
		{
			// Rows 4 to 7: BY has rows 4 and 6.
			name:       "starts on a row the channel has",
			startY:     4,
			contiguous: join(by(4), by(6), y(4), y(5), y(6), y(7)),
			scanline:   join(by(4), y(4), y(5), by(6), y(6), y(7)),
		},
		{
			// Rows 5 to 8: BY has rows 6 and 8, and the chunk's first
			// scanline holds Y alone.
			name:       "starts between two of its rows",
			startY:     5,
			contiguous: join(by(6), by(8), y(5), y(6), y(7), y(8)),
			scanline:   join(y(5), by(6), y(6), y(7), by(8), y(8)),
		},
		{
			// Rows -3 to 0, for a window that starts below zero: BY has rows
			// -2 and 0. The row arguments are the low byte of each.
			name:       "negative rows",
			startY:     -3,
			contiguous: join(by(0xFE), by(0), y(0xFD), y(0xFE), y(0xFF), y(0)),
			scanline:   join(y(0xFD), by(0xFE), y(0xFE), y(0xFF), by(0), y(0)),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := pizChannelContiguousToScanline(tc.contiguous, channels, 4, tc.startY, 4)
			if err != nil {
				t.Fatalf("pizChannelContiguousToScanline: %v", err)
			}
			if !bytes.Equal(got, tc.scanline) {
				t.Errorf("pizChannelContiguousToScanline:\n got  % x\n want % x", got, tc.scanline)
			}
			got, err = pizScanlineToChannelContiguous(tc.scanline, channels, 4, tc.startY, 4)
			if err != nil {
				t.Fatalf("pizScanlineToChannelContiguous: %v", err)
			}
			if !bytes.Equal(got, tc.contiguous) {
				t.Errorf("pizScanlineToChannelContiguous:\n got  % x\n want % x", got, tc.contiguous)
			}
		})
	}
}

// TestPizRearrangeRefusesWrongSize holds the two functions to an error when
// the data is not the size the channels call for. Each used to return such
// data as it was given, which is how bytes in one order were passed on as if
// they were in the other.
func TestPizRearrangeRefusesWrongSize(t *testing.T) {
	channels := []Channel{
		{Name: "BY", Type: PixelTypeHalf, XSampling: 2, YSampling: 2},
		{Name: "Y", Type: PixelTypeHalf, XSampling: 1, YSampling: 1},
	}
	// Four scanlines from row 0, four pixels wide: 2 rows of 4 bytes and 4 of 8.
	const size = 2*4 + 4*8
	for _, n := range []int{0, size - 8, size - 1, size + 1, 4*4 + 4*8} {
		data := make([]byte, n)
		if got, err := pizChannelContiguousToScanline(data, channels, 4, 0, 4); !errors.Is(err, ErrInvalidChunkSize) || got != nil {
			t.Errorf("pizChannelContiguousToScanline(%d bytes for a chunk of %d) = %d bytes, %v; want ErrInvalidChunkSize and no data",
				n, size, len(got), err)
		}
		if got, err := pizScanlineToChannelContiguous(data, channels, 4, 0, 4); !errors.Is(err, ErrInvalidChunkSize) || got != nil {
			t.Errorf("pizScanlineToChannelContiguous(%d bytes for a chunk of %d) = %d bytes, %v; want ErrInvalidChunkSize and no data",
				n, size, len(got), err)
		}
	}
}
