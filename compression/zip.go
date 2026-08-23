// Package compression provides compression algorithms for OpenEXR files.
package compression

import (
	"bytes"
	"errors"
	"io"
	"sync"

	"github.com/klauspost/compress/flate"
	"github.com/klauspost/compress/zlib"
)

// ZIP compression errors
var (
	ErrZIPCorrupted = errors.New("compression: corrupted ZIP data")
	ErrZIPOverflow  = errors.New("compression: ZIP decompressed size overflow")
)

// CompressionLevel represents a zlib compression level.
// Valid values are -2 to 9, where:
//   - -2: Huffman-only compression (klauspost extension)
//   - -1: Default compression (level 6)
//   - 0: No compression (store)
//   - 1: Best speed
//   - 9: Best compression
type CompressionLevel int

// Standard compression levels
const (
	CompressionLevelHuffmanOnly CompressionLevel = -2 // Huffman-only (fastest, klauspost)
	CompressionLevelDefault     CompressionLevel = -1 // Default (level 6)
	CompressionLevelNone        CompressionLevel = 0  // No compression
	CompressionLevelBestSpeed   CompressionLevel = 1  // Best speed
	CompressionLevelBestSize    CompressionLevel = 9  // Best compression
)

// FLevel represents the compression level category from zlib header.
// This is a 2-bit field in the zlib header indicating the general
// compression level category, not the exact level.
type FLevel int

const (
	FLevelFastest FLevel = 0 // Fastest algorithm (levels -2, 0, 1)
	FLevelFast    FLevel = 1 // Fast algorithm (levels 2, 3, 4, 5)
	FLevelDefault FLevel = 2 // Default algorithm (levels 6, -1)
	FLevelBest    FLevel = 3 // Maximum compression (levels 7, 8, 9)
)

// FLevelToLevel returns a representative compression level for an FLevel.
// Since FLEVEL only encodes 4 categories, we return a typical level for each:
//   - FLevelFastest -> 1 (best speed)
//   - FLevelFast -> 4 (middle of fast range)
//   - FLevelDefault -> 6 (default)
//   - FLevelBest -> 9 (best compression)
func FLevelToLevel(fl FLevel) CompressionLevel {
	switch fl {
	case FLevelFastest:
		return 1
	case FLevelFast:
		return 4
	case FLevelDefault:
		return CompressionLevelDefault
	case FLevelBest:
		return 9
	default:
		return CompressionLevelDefault
	}
}

// DetectZlibFLevel extracts the FLEVEL from zlib compressed data.
// Returns the FLevel and true if successful, or 0 and false if the
// data is too short or has an invalid header.
func DetectZlibFLevel(data []byte) (FLevel, bool) {
	if len(data) < 2 {
		return 0, false
	}

	// Validate zlib header
	cmf := data[0]
	flg := data[1]

	// Check compression method (must be 8 = deflate)
	if cmf&0x0f != 8 {
		return 0, false
	}

	// Check header checksum
	h := uint16(cmf)<<8 | uint16(flg)
	if h%31 != 0 {
		return 0, false
	}

	// Extract FLEVEL from bits 6-7 of FLG byte
	flevel := FLevel((flg >> 6) & 0x03)
	return flevel, true
}

// Pool for zlib writers to reduce allocations.
// Each pooled item contains both the writer and its destination buffer.
type zlibWriterPoolItem struct {
	writer *zlib.Writer
	buf    *bytes.Buffer
}

var zlibWriterPool = sync.Pool{
	New: func() any {
		buf := new(bytes.Buffer)
		w, _ := zlib.NewWriterLevel(buf, zlib.DefaultCompression)
		return &zlibWriterPoolItem{writer: w, buf: buf}
	},
}

// ZIPCompress compresses data using OpenEXR's ZIP encoding at default level.
//
// The ZIP format in OpenEXR is:
//  1. Reorder bytes into even and odd halves
//  2. Apply the horizontal differencing predictor to the reordered stream
//  3. Compress with zlib
//
// The order matters: the predictor runs over the reordered bytes, not the
// original ones. Doing it the other way round is self-inverse, so it round-trips
// against a matching decompressor while producing a stream no conforming
// OpenEXR reader can decode.
//
// Note: the reorder and predictor steps are applied by the caller (see
// predictor.DeconstructBytes). This function only performs the zlib step.
func ZIPCompress(src []byte) ([]byte, error) {
	return ZIPCompressLevel(src, CompressionLevelDefault)
}

// ZIPCompressLevel compresses data using the specified compression level.
// Level should be -2 to 9:
//   - -2: Huffman-only (fastest, klauspost extension)
//   - -1: Default compression (level 6)
//   - 0: No compression
//   - 1-9: Increasing compression (1=fastest, 9=best)
//
// For deterministic round-trip, use the same level that was detected
// from the original compressed data via DetectZlibFLevel.
func ZIPCompressLevel(src []byte, level CompressionLevel) ([]byte, error) {
	if len(src) == 0 {
		return nil, nil
	}

	// Use pool for default level (most common case)
	if level == CompressionLevelDefault {
		item := zlibWriterPool.Get().(*zlibWriterPoolItem)
		item.buf.Reset()
		item.writer.Reset(item.buf)

		if _, err := item.writer.Write(src); err != nil {
			item.writer.Close()
			zlibWriterPool.Put(item)
			return nil, err
		}

		if err := item.writer.Close(); err != nil {
			zlibWriterPool.Put(item)
			return nil, err
		}

		result := make([]byte, item.buf.Len())
		copy(result, item.buf.Bytes())
		zlibWriterPool.Put(item)

		return result, nil
	}

	// Non-default level: create temporary writer
	buf := new(bytes.Buffer)
	w, err := zlib.NewWriterLevel(buf, int(level))
	if err != nil {
		return nil, err
	}

	if _, err := w.Write(src); err != nil {
		w.Close()
		return nil, err
	}

	if err := w.Close(); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

// zlibReaderPoolItem wraps a zlib reader for pooling
type zlibReaderPoolItem struct {
	reader io.ReadCloser
	srcBuf *bytes.Reader
}

var zlibReaderPool = sync.Pool{
	New: func() any {
		return &zlibReaderPoolItem{
			srcBuf: bytes.NewReader(nil),
		}
	},
}

// ZIPDecompress decompresses ZIP-encoded data.
// The expectedSize parameter is the expected decompressed size.
func ZIPDecompress(src []byte, expectedSize int) ([]byte, error) {
	dst, _, err := ZIPDecompressWithLevel(src, expectedSize)
	return dst, err
}

// ZIPDecompressWithLevel decompresses ZIP-encoded data and returns the
// detected FLevel from the zlib header. This allows callers to preserve
// the compression level for deterministic round-trip.
func ZIPDecompressWithLevel(src []byte, expectedSize int) ([]byte, FLevel, error) {
	if len(src) == 0 {
		if expectedSize != 0 {
			return nil, FLevelDefault, ErrZIPCorrupted
		}
		return nil, FLevelDefault, nil
	}

	// Detect FLevel before decompression
	flevel, ok := DetectZlibFLevel(src)
	if !ok {
		return nil, FLevelDefault, ErrZIPCorrupted
	}

	dst := make([]byte, expectedSize)
	if err := ZIPDecompressTo(dst, src); err != nil {
		return nil, flevel, err
	}
	return dst, flevel, nil
}

// ZIPDecompressTo decompresses ZIP-encoded data into the provided buffer.
// The dst buffer must be exactly the right size for the decompressed data.
func ZIPDecompressTo(dst, src []byte) error {
	if len(src) == 0 {
		if len(dst) != 0 {
			return ErrZIPCorrupted
		}
		return nil
	}

	// Fast path: inflate the deflate payload directly and verify the trailing
	// Adler-32 with adler32Fast, which is 1.4x the standard library's rate.
	//
	// This exists because the checksum is 33% of a ZIP read at one core, and
	// the zlib wrapper computes it with hash/adler32 where we cannot reach it.
	// The path is deliberately conservative: it applies only to the standard
	// stream OpenEXR writes — deflate method, 32 KiB window, no preset
	// dictionary — and anything else falls through to the wrapper below rather
	// than being decoded by a parser that has not been proven against it.
	// A wrong checksum is not treated as a licence to continue: it returns
	// ErrZIPCorrupted exactly as the wrapper would.
	if err := zipInflateFast(dst, src); err != errZIPNotFastPath {
		return err
	}

	// Get pooled reader
	item := zlibReaderPool.Get().(*zlibReaderPoolItem)
	item.srcBuf.Reset(src)

	var err error
	if item.reader == nil {
		item.reader, err = zlib.NewReader(item.srcBuf)
		if err != nil {
			zlibReaderPool.Put(item)
			return ErrZIPCorrupted
		}
	} else {
		// Reset existing reader - zlib.Resetter interface
		if resetter, ok := item.reader.(zlib.Resetter); ok {
			err = resetter.Reset(item.srcBuf, nil)
			if err != nil {
				// If reset fails, create new reader
				item.reader.Close()
				item.reader, err = zlib.NewReader(item.srcBuf)
				if err != nil {
					zlibReaderPool.Put(item)
					return ErrZIPCorrupted
				}
			}
		} else {
			// Fallback: close and create new
			item.reader.Close()
			item.reader, err = zlib.NewReader(item.srcBuf)
			if err != nil {
				zlibReaderPool.Put(item)
				return ErrZIPCorrupted
			}
		}
	}

	n, err := io.ReadFull(item.reader, dst)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		zlibReaderPool.Put(item)
		return ErrZIPCorrupted
	}

	zlibReaderPool.Put(item)

	if n != len(dst) {
		return ErrZIPCorrupted
	}

	return nil
}

// errZIPNotFastPath signals that a stream is not one zipInflateFast handles, so
// the caller should use the zlib wrapper instead. It is never returned to a
// caller of ZIPDecompressTo.
var errZIPNotFastPath = errors.New("compression: not a fast-path zlib stream")

// flateReaderPool holds raw deflate readers for the fast path.
var flateReaderPool = sync.Pool{New: func() any { return nil }}

// zipInflateFast inflates a standard zlib stream into dst and checks its
// Adler-32 trailer.
//
// The zlib container is two header bytes, the deflate payload, and a four-byte
// big-endian Adler-32 of the uncompressed data (RFC 1950). The header's low
// nibble is the compression method, which must be 8; bit 5 of the second byte
// is the preset-dictionary flag, which OpenEXR never sets and which this path
// declines to handle; and the two bytes together must be a multiple of 31.
//
// Anything that does not match returns errZIPNotFastPath so the caller falls
// back. That is the difference between an optimisation and a second, less
// tested parser of the same format.
func zipInflateFast(dst, src []byte) error {
	if len(src) < 6 {
		return errZIPNotFastPath
	}
	cmf, flg := src[0], src[1]
	if cmf&0x0F != 8 || cmf>>4 > 7 || flg&0x20 != 0 ||
		(uint16(cmf)<<8|uint16(flg))%31 != 0 {
		return errZIPNotFastPath
	}

	payload := src[2 : len(src)-4]
	want := uint32(src[len(src)-4])<<24 | uint32(src[len(src)-3])<<16 |
		uint32(src[len(src)-2])<<8 | uint32(src[len(src)-1])

	var fr io.ReadCloser
	if v := flateReaderPool.Get(); v != nil {
		fr = v.(io.ReadCloser)
		if r, ok := fr.(flate.Resetter); ok {
			if err := r.Reset(bytes.NewReader(payload), nil); err != nil {
				fr = flate.NewReader(bytes.NewReader(payload))
			}
		} else {
			fr = flate.NewReader(bytes.NewReader(payload))
		}
	} else {
		fr = flate.NewReader(bytes.NewReader(payload))
	}

	n, err := io.ReadFull(fr, dst)
	flateReaderPool.Put(fr)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return ErrZIPCorrupted
	}
	if n != len(dst) {
		return ErrZIPCorrupted
	}
	if adler32Fast(dst) != want {
		return ErrZIPCorrupted
	}
	return nil
}
