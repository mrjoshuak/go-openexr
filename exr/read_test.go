package exr

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// Helper to open a test file - returns the EXR file and a cleanup function
func openTestFile(t *testing.T, name string) (*File, func()) {
	t.Helper()
	path := filepath.Join("testdata", name)
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	stat, err := f.Stat()
	if err != nil {
		f.Close()
		t.Fatalf("Failed to stat %s: %v", name, err)
	}

	exrFile, err := OpenReader(f, stat.Size())
	if err != nil {
		f.Close()
		t.Fatalf("Failed to open %s: %v", name, err)
	}
	return exrFile, func() { f.Close() }
}

// TestReadScanlineFiles reads one image in each lossless scanline compression.
// Every file must decode to the samples the reference reads, and so to the same
// samples as the uncompressed one.
func TestReadScanlineFiles(t *testing.T) {
	base, cleanup := openTestFile(t, "comp_none.exr")
	defer cleanup()
	want, err := readFlatPart(base, 0)
	if err != nil {
		t.Fatalf("comp_none.exr: %v", err)
	}

	tests := []struct {
		name        string
		compression Compression
	}{
		{"comp_none.exr", CompressionNone},
		{"comp_rle.exr", CompressionRLE},
		{"comp_zip.exr", CompressionZIP},
		{"comp_zips.exr", CompressionZIPS},
		{"comp_piz.exr", CompressionPIZ},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, cleanup := openTestFile(t, tt.name)
			defer cleanup()

			header := f.Header(0)
			if header == nil {
				t.Fatal("Header is nil")
			}
			if header.Compression() != tt.compression {
				t.Errorf("Compression = %v, want %v", header.Compression(), tt.compression)
			}
			dw := header.DataWindow()
			if dw != base.Header(0).DataWindow() {
				t.Fatalf("DataWindow = %v, comp_none.exr has %v", dw, base.Header(0).DataWindow())
			}

			got, err := readFlatPart(f, 0)
			if err != nil {
				t.Fatalf("ReadPixels: %v", err)
			}
			requireReferenceSamples(t, tt.name, 0, dw, got)
			requireSameSamples(t, dw, header.Channels(), got, want)
		})
	}
}

// TestReadSubsampledB44File: comp_b44.exr is a valid file, but its chroma is
// subsampled, which this library does not read. It must refuse, not return an
// image; see TestReadFlowersFile.
func TestReadSubsampledB44File(t *testing.T) {
	f, cleanup := openTestFile(t, "comp_b44.exr")
	defer cleanup()

	if c := f.Header(0).Compression(); c != CompressionB44 {
		t.Errorf("Compression = %v, want %v", c, CompressionB44)
	}
	requireSubsampledRefusal(t, "comp_b44.exr", f)
}

func TestReadTiledFile(t *testing.T) {
	f, cleanup := openTestFile(t, "tiled.exr")
	defer cleanup()
	if f == nil {
		return
	}

	header := f.Header(0)
	if header == nil {
		t.Fatal("Header is nil")
	}

	if !header.IsTiled() {
		t.Error("Expected tiled file")
	}

	td := header.TileDescription()
	t.Logf("Tile size: %dx%d", td.XSize, td.YSize)
	t.Logf("Level mode: %d", td.Mode)

	// Create tiled reader
	reader, err := NewTiledReader(f)
	if err != nil {
		t.Fatalf("NewTiledReader error: %v", err)
	}

	// Get dimensions
	dw := header.DataWindow()
	width := int(dw.Width())
	height := int(dw.Height())

	// Create frame buffer
	fb := NewFrameBuffer()
	for i := 0; i < header.Channels().Len(); i++ {
		ch := header.Channels().At(i)
		fb.Set(ch.Name, NewSlice(PixelTypeFloat, make([]byte, width*height*4), width, height))
	}

	reader.SetFrameBuffer(fb)

	// Read all tiles
	numTilesX := reader.NumTilesX()
	numTilesY := reader.NumTilesY()
	t.Logf("Tiles: %dx%d", numTilesX, numTilesY)

	if err := reader.ReadTiles(0, 0, numTilesX-1, numTilesY-1); err != nil {
		t.Fatalf("ReadTiles: %v", err)
	}
	requireTiledGradient(t, fb, 0, 0, width-1, height-1)

	// The buffer above converts to float. Read again in the file's own type,
	// which is what the reference hashed.
	native, err := readFlatPart(f, 0)
	if err != nil {
		t.Fatalf("ReadTiles: %v", err)
	}
	requireReferenceSamples(t, "tiled.exr", 0, dw, native)
}

// TestReadFlowersFile covers Flowers.exr, which is B44 with Y at full
// resolution and RY/BY at ySampling 2.
//
// Such a channel appears on only every second scanline of a chunk, so the chunk
// is not "one row per channel per scanline" the way the B44 codec here assumes.
// Reading it as if it were shifts every channel's bytes and leaves the tail of
// each chunk zeroed. This test used to assert only that ReadPixels returned no
// error, which it did, while returning that silently wrong image.
//
// Until B44 lays those rows out, the honest answer is a refusal, and this test
// pins it. The reference implementation does read this file (exrmetrics
// rewrites it). OpenImageIO does not: oiiotool reports
// `Subsampled channels are not supported (channel "BY" has sampling 2,2)`.
// The other codecs read subsampled channels here; conformance_subsampled_test.go
// holds PIZ to the reference's files.
func TestReadFlowersFile(t *testing.T) {
	f, cleanup := openTestFile(t, "Flowers.exr")
	defer cleanup()
	if f == nil {
		return
	}

	header := f.Header(0)
	if header == nil {
		t.Fatal("Header is nil")
	}

	t.Logf("Flowers.exr:")
	t.Logf("  Compression: %s", header.Compression())
	t.Logf("  DataWindow: %v", header.DataWindow())
	t.Logf("  Channels: %d", header.Channels().Len())

	for i := 0; i < header.Channels().Len(); i++ {
		ch := header.Channels().At(i)
		t.Logf("    %s: %s", ch.Name, ch.Type)
	}

	// Read the file
	reader, err := NewScanlineReader(f)
	if err != nil {
		t.Fatalf("NewScanlineReader error: %v", err)
	}

	dw := header.DataWindow()
	width := int(dw.Width())
	height := int(dw.Height())

	fb := NewFrameBuffer()
	bufs := make(map[string][]byte)
	for i := 0; i < header.Channels().Len(); i++ {
		ch := header.Channels().At(i)
		buf := make([]byte, width*height*4)
		bufs[ch.Name] = buf
		fb.Set(ch.Name, NewSlice(PixelTypeFloat, buf, width, height))
	}

	reader.SetFrameBuffer(fb)
	err = reader.ReadPixels(int(dw.Min.Y), int(dw.Max.Y))
	if !errors.Is(err, ErrSubsampledChannels) {
		t.Fatalf("ReadPixels of a ySampling=2 file: got %v, want ErrSubsampledChannels", err)
	}

	// And no half-decoded image may be left behind under the guise of a
	// successful read.
	for name, buf := range bufs {
		for _, b := range buf {
			if b != 0 {
				t.Fatalf("channel %s: frame buffer was written by a failed read", name)
			}
		}
	}
}

// TestReadDWAFiles holds the two DWA files to the reference's own decode of
// them, within the bounds conformance_dwa_test.go sets for the codec.
func TestReadDWAFiles(t *testing.T) {
	tests := []struct {
		name        string
		compression Compression
	}{
		{"comp_dwaa_v2.exr", CompressionDWAA},
		{"comp_dwab_v2.exr", CompressionDWAB},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, cleanup := openTestFile(t, tt.name)
			defer cleanup()

			if c := f.Header(0).Compression(); c != tt.compression {
				t.Errorf("Compression = %v, want %v", c, tt.compression)
			}
			requireReferenceDwa(t, tt.name, f)
		})
	}
}

func TestFileHeader(t *testing.T) {
	f, cleanup := openTestFile(t, "sample.exr")
	defer cleanup()
	if f == nil {
		return
	}

	// Test File methods
	if f.NumParts() != 1 {
		t.Errorf("NumParts() = %d, want 1", f.NumParts())
	}

	header := f.Header(0)
	if header == nil {
		t.Fatal("Header(0) returned nil")
	}

	// Test out of bounds
	if f.Header(1) != nil {
		t.Error("Header(1) should return nil for single-part file")
	}

	if f.Header(-1) != nil {
		t.Error("Header(-1) should return nil")
	}
}

func TestFileVersion(t *testing.T) {
	f, cleanup := openTestFile(t, "sample.exr")
	defer cleanup()
	if f == nil {
		return
	}

	version := f.Version()
	if version != 2 {
		t.Errorf("Version = %d, want 2", version)
	}
}

func TestOpenFile(t *testing.T) {
	path := filepath.Join("testdata", "sample.exr")
	f, err := OpenFile(path)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	defer f.Close()

	if f == nil {
		t.Fatal("OpenFile returned nil")
	}

	header := f.Header(0)
	if header == nil {
		t.Fatal("Header is nil")
	}
}

func TestHeaderAttributesFromFile(t *testing.T) {
	f, cleanup := openTestFile(t, "Flowers.exr")
	defer cleanup()
	if f == nil {
		return
	}

	header := f.Header(0)

	// Test various attribute accessors
	dw := header.DataWindow()
	if dw.Width() <= 0 || dw.Height() <= 0 {
		t.Error("DataWindow has invalid dimensions")
	}

	displayW := header.DisplayWindow()
	if displayW.Width() <= 0 || displayW.Height() <= 0 {
		t.Error("DisplayWindow has invalid dimensions")
	}

	// Test compression
	comp := header.Compression()
	t.Logf("Compression: %s", comp)

	// Test line order
	order := header.LineOrder()
	t.Logf("LineOrder: %v", order)

	// Test pixel aspect ratio
	par := header.PixelAspectRatio()
	t.Logf("PixelAspectRatio: %f", par)

	// Test screen window center/width
	center := header.ScreenWindowCenter()
	t.Logf("ScreenWindowCenter: %v", center)

	width := header.ScreenWindowWidth()
	t.Logf("ScreenWindowWidth: %f", width)
}

func TestScanlineReaderMethods(t *testing.T) {
	f, cleanup := openTestFile(t, "comp_none.exr")
	defer cleanup()
	if f == nil {
		return
	}

	reader, err := NewScanlineReader(f)
	if err != nil {
		t.Fatalf("NewScanlineReader error: %v", err)
	}

	// Test Header method
	header := reader.Header()
	if header == nil {
		t.Error("Header() returned nil")
	}

	// Test DataWindow method
	dw := reader.DataWindow()
	if dw.Width() <= 0 {
		t.Error("DataWindow has invalid width")
	}
}

func TestTiledReaderMethods(t *testing.T) {
	f, cleanup := openTestFile(t, "tiled.exr")
	defer cleanup()
	if f == nil {
		return
	}

	reader, err := NewTiledReader(f)
	if err != nil {
		t.Fatalf("NewTiledReader error: %v", err)
	}

	// Test Header method
	header := reader.Header()
	if header == nil {
		t.Error("Header() returned nil")
	}

	// Test DataWindow method
	dw := reader.DataWindow()
	if dw.Width() <= 0 {
		t.Error("DataWindow has invalid width")
	}

	// Test TileDescription method
	td := reader.TileDescription()
	if td.XSize == 0 || td.YSize == 0 {
		t.Error("TileDescription has invalid tile size")
	}

	// Test NumTilesX/Y
	numX := reader.NumTilesX()
	numY := reader.NumTilesY()
	if numX <= 0 || numY <= 0 {
		t.Errorf("NumTiles = %d x %d, expected positive", numX, numY)
	}

	// Test NumXLevels/NumYLevels
	xLevels := reader.NumXLevels()
	yLevels := reader.NumYLevels()
	t.Logf("Levels: %d x %d", xLevels, yLevels)
}

func TestReadSingleTile(t *testing.T) {
	f, cleanup := openTestFile(t, "tiled.exr")
	defer cleanup()
	if f == nil {
		return
	}

	reader, err := NewTiledReader(f)
	if err != nil {
		t.Fatalf("NewTiledReader error: %v", err)
	}

	header := reader.Header()
	dw := header.DataWindow()
	width := int(dw.Width())
	height := int(dw.Height())

	fb := NewFrameBuffer()
	for i := 0; i < header.Channels().Len(); i++ {
		ch := header.Channels().At(i)
		fb.Set(ch.Name, NewSlice(PixelTypeFloat, make([]byte, width*height*4), width, height))
	}

	reader.SetFrameBuffer(fb)

	// Read single tile
	if err := reader.ReadTile(0, 0); err != nil {
		t.Fatalf("ReadTile: %v", err)
	}
	td := reader.TileDescription()
	requireTiledGradient(t, fb, 0, 0, int(td.XSize)-1, int(td.YSize)-1)
}

func TestReadTileLevel(t *testing.T) {
	f, cleanup := openTestFile(t, "tiled.exr")
	defer cleanup()
	if f == nil {
		return
	}

	reader, err := NewTiledReader(f)
	if err != nil {
		t.Fatalf("NewTiledReader error: %v", err)
	}

	header := reader.Header()
	dw := header.DataWindow()
	width := int(dw.Width())
	height := int(dw.Height())

	fb := NewFrameBuffer()
	for i := 0; i < header.Channels().Len(); i++ {
		ch := header.Channels().At(i)
		fb.Set(ch.Name, NewSlice(PixelTypeFloat, make([]byte, width*height*4), width, height))
	}

	reader.SetFrameBuffer(fb)

	// Read tile at level 0
	if err := reader.ReadTileLevel(0, 0, 0, 0); err != nil {
		t.Fatalf("ReadTileLevel: %v", err)
	}
	td := reader.TileDescription()
	requireTiledGradient(t, fb, 0, 0, int(td.XSize)-1, int(td.YSize)-1)
}
