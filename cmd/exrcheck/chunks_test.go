package main

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrjoshuak/go-openexr/exr"
)

// exrcheck has to know how many bytes a chunk's samples take uncompressed
// before it can say whether the chunk is sound. It used to work that out for
// itself, codec by codec, and disagreed with the readers about level sizes and
// about chunks stored raw. The files here were written by the OpenEXR
// reference implementation, so they are valid by definition.

func conformancePath(name string) string {
	return filepath.Join("..", "..", "exr", "testdata", "conformance", name+".exr")
}

// TestValidateFileAcceptsRawStoredChunks covers chunks that did not shrink. A
// writer stores those as they are whatever the compression, and exrcheck gave
// them to the RLE and ZIP decoders regardless.
func TestValidateFileAcceptsRawStoredChunks(t *testing.T) {
	for _, name := range []string{
		"noise_half_rle",
		"noise_half_zip",
		"noise_half_zips",
		"noise_float_rle",
		"noise_float_zip",
		"noise_float_zips",
	} {
		t.Run(name, func(t *testing.T) {
			requireValid(t, conformancePath(name))
		})
	}
}

// TestValidateFileAcceptsTiledLevels covers mipmaps and ripmaps in both
// rounding modes. exrcheck rounded every level up whatever the header said.
func TestValidateFileAcceptsTiledLevels(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mode     exr.LevelMode
		rounding exr.LevelRoundingMode
	}{
		{"tiled_mip_down", exr.LevelModeMipmap, exr.LevelRoundDown},
		{"tiled_mip_up", exr.LevelModeMipmap, exr.LevelRoundUp},
		{"tiled_rip_down", exr.LevelModeRipmap, exr.LevelRoundDown},
		{"tiled_rip_up", exr.LevelModeRipmap, exr.LevelRoundUp},
	} {
		for _, codec := range []string{"zip", "piz"} {
			t.Run(tc.name+"_"+codec, func(t *testing.T) {
				path := conformancePath(tc.name + "_" + codec)

				// The fixture has to be what its name says, or this proves
				// nothing about levels.
				_, f := openFixture(t, path)
				h := f.Header(0)
				td := h.TileDescription()
				if td == nil || td.Mode != tc.mode || td.RoundingMode != tc.rounding || h.NumXLevels() < 3 {
					t.Fatalf("%s is not the tiled file this test needs: %+v", path, td)
				}

				requireValid(t, path)
			})
		}
	}
}

// TestValidateFileAcceptsHTJ2K covers the two HTJ2K compressions, 256 and 32
// rows to a chunk. exrcheck did not know either and called both invalid.
func TestValidateFileAcceptsHTJ2K(t *testing.T) {
	for name, want := range map[string]exr.Compression{
		"grad_half_htj2k256": exr.CompressionHTJ2K256,
		"grad_half_htj2k32":  exr.CompressionHTJ2K32,
	} {
		t.Run(name, func(t *testing.T) {
			path := conformancePath(name)
			_, f := openFixture(t, path)
			if got := f.Header(0).Compression(); got != want {
				t.Fatalf("%s is compressed with %s, want %s", path, got, want)
			}
			requireValid(t, path)
		})
	}
}

// TestValidateFileAcceptsConformanceCorpus runs exrcheck over every file the
// reference implementation wrote for this repository.
func TestValidateFileAcceptsConformanceCorpus(t *testing.T) {
	paths, err := filepath.Glob(conformancePath("*"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatal("the conformance corpus is missing")
	}
	for _, path := range paths {
		t.Run(strings.TrimSuffix(filepath.Base(path), ".exr"), func(t *testing.T) {
			requireValid(t, path)
		})
	}
}

// TestValidateFileRejectsDamagedChunks keeps the tests above from being passed
// by accepting everything. Each case damages one chunk of a valid file, and
// each is a file the reference refuses: checkOpenEXRFile, from OpenEXR 3.5.5,
// was run on every one of them.
func TestValidateFileRejectsDamagedChunks(t *testing.T) {
	truncate := func(leader, data []byte) []byte { return data[:len(data)-4] }
	extend := func(leader, data []byte) []byte { return append(data, 1, 2, 3, 4) }
	pad := func(leader, data []byte) []byte { return append(data, make([]byte, 100000)...) }
	invert := func(leader, data []byte) []byte {
		for i := range data {
			data[i] ^= 0xff
		}
		return data
	}
	// The first field of a leader is the chunk's row, or its tile's column.
	move := func(leader, data []byte) []byte { leader[0]++; return data }

	for _, tc := range []struct {
		fixture string
		kind    string
		damage  func(leader, data []byte) []byte
	}{
		{"grad_half_none", "truncated", truncate},
		{"grad_half_none", "extended", extend},
		{"grad_half_none", "moved", move},
		{"grad_half_rle", "truncated", truncate},
		{"grad_half_rle", "inverted", invert},
		{"grad_half_zip", "truncated", truncate},
		{"grad_half_zip", "inverted", invert},
		{"grad_half_zip", "moved", move},
		{"grad_half_piz", "truncated", truncate},
		{"grad_half_piz", "inverted", invert},
		{"grad_half_piz", "padded", pad},
		// The damaged chunk of each of these is stored raw.
		{"noise_half_rle", "truncated", truncate},
		{"noise_half_rle", "extended", extend},
		{"noise_half_zip", "truncated", truncate},
		{"noise_half_zip", "extended", extend},
		{"noise_half_zip", "moved", move},
		{"noise_half_piz", "truncated", truncate},
		{"noise_half_piz", "extended", extend},
		// HTJ2K chunks are not decoded, but their place is checked.
		{"grad_half_htj2k256", "moved", move},
		{"grad_half_htj2k32", "moved", move},
		{"tiled_mip_down_zip", "truncated", truncate},
		{"tiled_mip_down_zip", "extended", extend},
		{"tiled_mip_down_zip", "moved", move},
		{"tiled_rip_up_piz", "truncated", truncate},
		{"tiled_rip_up_piz", "moved", move},
	} {
		t.Run(tc.fixture+"/"+tc.kind, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "chunk.exr")

			// The control: rewriting the chunk without damage changes nothing.
			intact := func(leader, data []byte) []byte { return data }
			if err := os.WriteFile(path, editLastChunk(t, tc.fixture, intact), 0o644); err != nil {
				t.Fatal(err)
			}
			requireValid(t, path)

			if err := os.WriteFile(path, editLastChunk(t, tc.fixture, tc.damage), 0o644); err != nil {
				t.Fatal(err)
			}
			res, err := validateFile(path, false)
			if err != nil {
				t.Fatal(err)
			}
			if res.IsValid() {
				t.Errorf("a file with a %s chunk was reported valid", tc.kind)
			}
			for _, issue := range res.Issues {
				if !strings.HasPrefix(issue.Message, "chunk ") {
					t.Errorf("refused for something other than its chunk: %s", issue.Message)
				}
			}
		})
	}
}

// editLastChunk returns a fixture with the chunk that ends the file replaced by
// what edit makes of it, and that chunk's size field brought up to date. No
// other chunk moves, so the offset table stays right.
func editLastChunk(t *testing.T, fixture string, edit func(leader, data []byte) []byte) []byte {
	t.Helper()
	raw, f := openFixture(t, conformancePath(fixture))

	var last int64
	for _, off := range f.Offsets(0) {
		last = max(last, off)
	}
	leaderSize := 8 // row, size
	if f.Header(0).IsTiled() {
		leaderSize = 20 // tile column and row, level x and y, size
	}
	leader := bytes.Clone(raw[last : int(last)+leaderSize])
	data := edit(leader, bytes.Clone(raw[int(last)+leaderSize:]))
	binary.LittleEndian.PutUint32(leader[leaderSize-4:], uint32(len(data)))

	out := bytes.Clone(raw[:last])
	out = append(out, leader...)
	return append(out, data...)
}

func openFixture(t *testing.T, path string) ([]byte, *exr.File) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := exr.OpenReader(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatal(err)
	}
	return raw, f
}
