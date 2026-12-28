package compression_test

// These tests, like the guard they hold, exist because go-jpeg2000 before
// 1.6.0 decodes only the first tile-part of a tile. When go.mod moves to
// 1.6.0: delete the guard (see the note at the top of htj2k_tileparts.go), this
// file and exr/htj2k_tileparts_test.go, and add grad_half_htj2k256 and
// grad_half_htj2k32 to the pixel comparison in exr/conformance_test.go against
// grad_half.golden.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"path/filepath"
	"testing"

	"github.com/mrjoshuak/go-openexr/compression"
	"github.com/mrjoshuak/go-openexr/exr"
)

// htChunk is one chunk of a reference-written fixture, with the samples the
// reference holds for it.
type htChunk struct {
	name     string
	header   []byte // the "HT" chunk header
	cs       []byte // the codestream
	channels []compression.HTJ2KChannelInfo
	want     []byte // packed samples, from the uncompressed twin
}

func (c htChunk) with(cs []byte) []byte {
	return append(append([]byte{}, c.header...), cs...)
}

// referenceHTChunks returns every chunk of the two fixtures OpenEXR 3.5.5 wrote
// with its tiles divided. The expected samples are grad_half_none.exr's chunks,
// which hold one uncompressed scanline each in the same packing.
func referenceHTChunks(t *testing.T) []htChunk {
	t.Helper()
	open := func(name string) *exr.File {
		f, err := exr.OpenFile(filepath.Join("..", "exr", "testdata", "conformance", name+".exr"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	read := func(f *exr.File, i int) []byte {
		_, data, err := f.ReadChunk(0, i)
		if err != nil {
			t.Fatal(err)
		}
		return append([]byte{}, data...)
	}

	none := open("grad_half_none")
	var lines [][]byte
	for i := 0; i < none.NumChunks(0); i++ {
		lines = append(lines, read(none, i))
	}

	var chunks []htChunk
	for _, name := range []string{"grad_half_htj2k256", "grad_half_htj2k32"} {
		f := open(name)
		h := f.Header(0)
		per := h.Compression().ScanlinesPerChunk()
		for i := 0; i < f.NumChunks(0); i++ {
			rows := lines[i*per:]
			if len(rows) > per {
				rows = rows[:per]
			}
			data := read(f, i)
			cs, _, err := compression.HTJ2KExtractCodestream(data)
			if err != nil {
				t.Fatal(err)
			}
			c := htChunk{name: name, header: data[:len(data)-len(cs)], cs: cs, want: bytes.Join(rows, nil)}
			for _, ch := range h.Channels().SortedByName() {
				c.channels = append(c.channels, compression.HTJ2KChannelInfo{
					Type: compression.HTJ2KPixelTypeHalf, Width: int(h.DataWindow().Width()),
					Height: len(rows), XSampling: 1, YSampling: 1, Name: ch.Name,
				})
			}
			chunks = append(chunks, c)
		}
	}
	return chunks
}

// tilePart is where a tile-part lies in a codestream, and what its SOT says.
type tilePart struct {
	sot, data, end    int
	tile, part, count int
}

// tileParts parses the codestream here rather than through the package, so the
// tests do not grade the walk they exercise.
func tileParts(t *testing.T, cs []byte) []tilePart {
	t.Helper()
	pos := 2
	for binary.BigEndian.Uint16(cs[pos:]) != 0xFF90 {
		pos += 2 + int(binary.BigEndian.Uint16(cs[pos+2:]))
	}
	var parts []tilePart
	for binary.BigEndian.Uint16(cs[pos:]) == 0xFF90 {
		p := tilePart{sot: pos, end: pos + int(binary.BigEndian.Uint32(cs[pos+6:])),
			tile: int(binary.BigEndian.Uint16(cs[pos+4:])), part: int(cs[pos+10]), count: int(cs[pos+11])}
		for pos += 12; binary.BigEndian.Uint16(cs[pos:]) != 0xFF93; {
			pos += 2 + int(binary.BigEndian.Uint16(cs[pos+2:]))
		}
		p.data = pos + 2
		parts = append(parts, p)
		pos = p.end
	}
	if !bytes.Equal(cs[pos:], []byte{0xFF, 0xD9}) {
		t.Fatalf("the tile-parts do not end at EOC")
	}
	return parts
}

// rejoin gives a one-tile codestream a single tile-part holding the same
// packets. Every packet byte stays the reference's; only the SOT changes. The
// TLM segment, which lists the old tile-part lengths, is blanked to a comment.
func rejoin(t *testing.T, cs []byte) []byte {
	t.Helper()
	parts := tileParts(t, cs)
	out := append([]byte{}, cs[:parts[0].data]...)
	for pos := 2; pos < parts[0].sot; pos += 2 + int(binary.BigEndian.Uint16(out[pos+2:])) {
		if binary.BigEndian.Uint16(out[pos:]) == 0xFF55 {
			binary.BigEndian.PutUint16(out[pos:], 0xFF64)
			binary.BigEndian.PutUint16(out[pos+4:], 0) // Rcom: binary
		}
	}
	for _, p := range parts {
		out = append(out, cs[p.data:p.end]...)
	}
	sot := out[parts[0].sot:]
	binary.BigEndian.PutUint32(sot[6:], uint32(len(sot)))
	sot[11] = 1
	return append(out, 0xFF, 0xD9)
}

// decodeEntryPoints is every function in the package that hands a codestream to
// go-jpeg2000 to be read.
var decodeEntryPoints = []struct {
	name string
	call func(src []byte, c htChunk) error
}{
	{"HTJ2KDecompress", func(src []byte, c htChunk) error {
		_, err := compression.HTJ2KDecompress(src, len(c.want), c.channels)
		return err
	}},
	{"HTJ2KDecompressTo", func(src []byte, c htChunk) error {
		return compression.HTJ2KDecompressTo(src, make([]byte, len(c.want)), c.channels)
	}},
	{"HTJ2KDecompressPartial", func(src []byte, c htChunk) error {
		_, err := compression.HTJ2KDecompressPartial(src, c.channels, nil)
		return err
	}},
	{"HTJ2KDecompressFloat", func(src []byte, c htChunk) error {
		_, _, err := compression.HTJ2KDecompressFloat(src, c.channels)
		return err
	}},
	{"HTJ2KExtractPackets", func(src []byte, c htChunk) error {
		_, _, err := compression.HTJ2KExtractPackets(src)
		return err
	}},
	{"HTJ2KBuildPacketIndex", func(src []byte, c htChunk) error {
		_, _, err := compression.HTJ2KBuildPacketIndex(src)
		return err
	}},
	{"HTJ2KNewProgressiveDecoder", func(src []byte, c htChunk) error {
		_, _, err := compression.HTJ2KNewProgressiveDecoder(src)
		return err
	}},
}

func TestHTJ2KTilePartsAreRefused(t *testing.T) {
	for _, c := range referenceHTChunks(t) {
		parts := tileParts(t, c.cs)
		if len(parts) != 6 {
			t.Fatalf("%s: %d tile-parts, want 6: the fixture no longer divides its tile", c.name, len(parts))
		}
		// The same chunk with TNsot zero, "count not given", in every part.
		uncounted := append([]byte{}, c.cs...)
		for _, p := range parts {
			uncounted[p.sot+11] = 0
		}
		for _, e := range decodeEntryPoints {
			if err := e.call(c.with(c.cs), c); !errors.Is(err, compression.ErrHTJ2KUnsupported) {
				t.Errorf("%s: %s returned %v, want ErrHTJ2KUnsupported", c.name, e.name, err)
			}
			if err := e.call(c.with(uncounted), c); !errors.Is(err, compression.ErrHTJ2KUnsupported) {
				t.Errorf("%s with TNsot 0: %s returned %v, want ErrHTJ2KUnsupported", c.name, e.name, err)
			}
		}
	}
}

// TestHTJ2KRejoinedTilePartsDecode is the positive control: the reference's own
// packets in a single tile-part are not refused, and decode to the reference's
// samples.
func TestHTJ2KRejoinedTilePartsDecode(t *testing.T) {
	for _, c := range referenceHTChunks(t) {
		joined := rejoin(t, c.cs)
		for _, e := range decodeEntryPoints {
			if err := e.call(c.with(joined), c); err != nil {
				t.Errorf("%s: %s refused a single tile-part: %v", c.name, e.name, err)
			}
		}
		// Psot zero: the tile-part runs to the end of the codestream.
		open := append([]byte{}, joined...)
		binary.BigEndian.PutUint32(open[tileParts(t, joined)[0].sot+6:], 0)
		for _, cs := range [][]byte{joined, open} {
			got, err := compression.HTJ2KDecompress(c.with(cs), len(c.want), c.channels)
			if err != nil {
				t.Errorf("%s: %v", c.name, err)
			} else if !bytes.Equal(got, c.want) {
				t.Errorf("%s: the rejoined chunk does not decode to the reference's samples", c.name)
			}
		}
	}
}

// TestHTJ2KTilePartHeaderDamage: a header the walk cannot follow is corruption,
// not a divided tile.
func TestHTJ2KTilePartHeaderDamage(t *testing.T) {
	c := referenceHTChunks(t)[0]
	joined := rejoin(t, c.cs)
	sot := tileParts(t, joined)[0].sot
	edit := func(at int, b ...byte) []byte {
		cs := append([]byte{}, joined...)
		copy(cs[at:], b)
		return cs
	}
	for name, cs := range map[string][]byte{
		"empty":                       {},
		"no SOC":                      edit(0, 0, 0),
		"main header cut":             joined[:sot-3],
		"main header without SOT":     joined[:sot],
		"zero-length segment":         edit(4, 0, 0),
		"SOT cut":                     joined[:sot+8],
		"wrong SOT length":            edit(sot+2, 0, 9),
		"Psot inside its own header":  edit(sot+6, 0, 0, 0, 5),
		"promised tile-parts missing": c.cs[:tileParts(t, c.cs)[0].end],
	} {
		_, err := compression.HTJ2KDecompress(c.with(cs), len(c.want), c.channels)
		if !errors.Is(err, compression.ErrHTJ2KCorrupted) {
			t.Errorf("%s: got %v, want ErrHTJ2KCorrupted", name, err)
		}
	}
}

// TestHTJ2KEncoderWritesOneTilePart: the guard must never refuse this library's
// own files, so the encoder must not divide a tile.
func TestHTJ2KEncoderWritesOneTilePart(t *testing.T) {
	for _, c := range referenceHTChunks(t) {
		for _, opts := range []*compression.HTJ2KEncodeOptions{nil, {PrecinctSizeLog2: 5}} {
			enc, err := compression.HTJ2KCompressOptions(c.want, c.channels[0].Height, c.channels, 128, opts)
			if err != nil {
				t.Fatal(err)
			}
			cs, _, err := compression.HTJ2KExtractCodestream(enc)
			if err != nil {
				t.Fatal(err)
			}
			if parts := tileParts(t, cs); len(parts) != 1 || parts[0].count != 1 {
				t.Errorf("%s: the encoder wrote tile-parts %+v, want one", c.name, parts)
			}
			for _, e := range decodeEntryPoints {
				if err := e.call(enc, c); err != nil {
					t.Errorf("%s: %s refused this library's own chunk: %v", c.name, e.name, err)
				}
			}
			got, err := compression.HTJ2KDecompress(enc, len(c.want), c.channels)
			if err != nil || !bytes.Equal(got, c.want) {
				t.Errorf("%s: this library's own chunk does not decode to its samples (err %v)", c.name, err)
			}
		}
	}
}

// TestHTJ2KPackedPacketHeadersAreNotEmptyPackets: a constant chunk's later
// tile-parts are all zero bytes, which are empty packets only while the packet
// headers are in the data. A PPM or PPT segment says they are not.
func TestHTJ2KPackedPacketHeadersAreNotEmptyPackets(t *testing.T) {
	f, err := exr.OpenFile(filepath.Join("..", "exr", "testdata", "conformance", "constant_half_htj2k32.exr"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	_, data, err := f.ReadChunk(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	cs, _, err := compression.HTJ2KExtractCodestream(data)
	if err != nil {
		t.Fatal(err)
	}
	c := htChunk{header: data[:len(data)-len(cs)]}
	for _, ch := range f.Header(0).Channels().SortedByName() {
		c.channels = append(c.channels, compression.HTJ2KChannelInfo{
			Type: compression.HTJ2KPixelTypeHalf, Width: 64, Height: 32, XSampling: 1, YSampling: 1, Name: ch.Name})
	}
	parts := tileParts(t, cs)

	// insert puts a segment at an offset, inside tile-part p if p >= 0.
	insert := func(at, p int, segment ...byte) []byte {
		out := append(append(append([]byte{}, cs[:at]...), segment...), cs[at:]...)
		if p >= 0 {
			psot := out[parts[p].sot+6:]
			binary.BigEndian.PutUint32(psot, binary.BigEndian.Uint32(psot)+uint32(len(segment)))
		}
		return out
	}
	for _, tc := range []struct {
		name    string
		cs      []byte
		refused bool
	}{
		{"as written", cs, false},
		{"a comment in the main header", insert(parts[0].sot, -1, 0xFF, 0x64, 0, 4, 0, 0), false},
		{"PPM", insert(parts[0].sot, -1, 0xFF, 0x60, 0, 4, 0, 0), true},
		{"PPT in the first tile-part", insert(parts[0].data-2, 0, 0xFF, 0x61, 0, 4, 0, 0), true},
		{"PPT in the last tile-part", insert(parts[5].data-2, 5, 0xFF, 0x61, 0, 4, 0, 0), true},
	} {
		_, err := compression.HTJ2KDecompress(c.with(tc.cs), 0, c.channels)
		if tc.refused && !errors.Is(err, compression.ErrHTJ2KUnsupported) {
			t.Errorf("%s: got %v, want ErrHTJ2KUnsupported", tc.name, err)
		}
		if !tc.refused && err != nil {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}
