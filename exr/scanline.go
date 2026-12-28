package exr

import (
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"

	"github.com/mrjoshuak/go-openexr/compression"
	"github.com/mrjoshuak/go-openexr/internal/chunkgeom"
	"github.com/mrjoshuak/go-openexr/internal/predictor"
)

// Scanline I/O errors
var (
	ErrNoFrameBuffer      = errors.New("exr: no frame buffer set")
	ErrScanlineOutOfRange = errors.New("exr: scanline out of range")

	// ErrSubsampledChannels reports a channel with ySampling > 1 in a place
	// that cannot lay its rows out. Such a channel has a row only on every
	// n-th scanline, so a chunk holds fewer of its rows than it has scanlines.
	// The scanline reader and writer place those rows for uncompressed, RLE,
	// ZIPS, ZIP, PIZ, PXR24 and DWA data. B44 and B44A build their blocks as
	// one row per channel per scanline and return this error, and so does the
	// multi-part writer for any codec. Going ahead anyway would give one
	// channel's bytes to another, which is why this is an error and not a
	// best-effort read. The reference implementation reads these files.
	// OpenImageIO refuses them.
	//
	// HTJ2K cannot carry a subsampled channel either, and says so under
	// another name: reading one returns an error that wraps
	// compression.ErrHTJ2KUnsupported, and not this one.
	ErrSubsampledChannels = errors.New("exr: subsampled channels (ySampling > 1) are not supported")
)

// checkNoYSubsampling rejects channel lists this library's chunk layout cannot
// represent. XSampling is fine: it only narrows each row. YSampling > 1 removes
// rows from some scanlines entirely.
func checkNoYSubsampling(channels []Channel) error {
	for _, ch := range channels {
		if ch.YSampling > 1 {
			return fmt.Errorf("%w: channel %q has ySampling %d", ErrSubsampledChannels, ch.Name, ch.YSampling)
		}
	}
	return nil
}

// zipDecompressBufPool provides reusable buffers for ZIP decompression.
// This is needed because decompressZIP is called from multiple goroutines
// in parallel read mode, so we can't use a shared buffer on ScanlineReader.
type zipDecompressBuf struct {
	data []byte
}

var zipDecompressBufPool = sync.Pool{
	New: func() any {
		return &zipDecompressBuf{}
	},
}

// channelInfo caches per-channel metadata to avoid map lookups in inner loops.
type channelInfo struct {
	ch              Channel
	slice           *Slice
	pixelsInChannel int
	bytesInChannel  int
}

// ScanlineReader reads scanline images from an EXR file.
type ScanlineReader struct {
	file        *File
	part        int
	header      *Header
	frameBuffer *FrameBuffer
	dataWindow  Box2i
	channelList *ChannelList

	// Cached data for performance (computed once, reused per chunk)
	sortedChannels []Channel
	cachedChannels []channelInfo // Cached channel info with slice pointers
	halfBuf        []uint16      // Reusable buffer for half conversion
	chunkHeaderBuf []byte        // Reusable buffer for chunk headers (8 or 12 bytes)
	chunkDataBuf   []byte        // Reusable buffer for chunk data
	// Note: ZIP decompression uses zipDecompressBufPool instead of a shared buffer
	// because decompressZIP is called from multiple goroutines in parallel mode

	// flevelOnce ensures FLEVEL detection happens only once (thread-safe)
	flevelOnce sync.Once
}

// NewScanlineReader creates a reader for a single-part scanline file.
func NewScanlineReader(f *File) (*ScanlineReader, error) {
	return NewScanlineReaderPart(f, 0)
}

// NewScanlineReaderPart creates a reader for a specific part of a file.
func NewScanlineReaderPart(f *File, part int) (*ScanlineReader, error) {
	if f == nil {
		return nil, ErrInvalidFile
	}
	h := f.Header(part)
	if h == nil {
		return nil, errors.New("exr: invalid part index")
	}

	if h.IsTiled() {
		return nil, errors.New("exr: cannot use ScanlineReader for tiled images")
	}

	cl := h.Channels()
	if cl == nil || cl.Len() == 0 {
		return nil, errors.New("exr: missing or empty channels attribute")
	}
	// Validate all channels have known pixel types and valid sampling
	for i := 0; i < cl.Len(); i++ {
		ch := cl.At(i)
		if ch.Type.Size() == 0 {
			return nil, errors.New("exr: channel has unknown pixel type")
		}
		if ch.XSampling == 0 || ch.YSampling == 0 {
			return nil, errors.New("exr: channel has invalid sampling (zero)")
		}
	}
	dw := h.DataWindow()

	// Validate data window dimensions
	width := int(dw.Width())
	height := int(dw.Height())
	if width <= 0 || height <= 0 {
		return nil, errors.New("exr: invalid data window dimensions")
	}
	// Limit to reasonable size to prevent OOM (64K x 64K max)
	const maxDimension = 65536
	if width > maxDimension || height > maxDimension {
		return nil, errors.New("exr: data window dimensions too large")
	}

	// Pre-sort channels by name (file order) once
	sortedChannels := cl.SortedByName()

	// Pre-allocate reusable buffers for performance
	halfBuf := make([]uint16, width)
	chunkHeaderSize := 8
	if f.IsMultiPart() {
		chunkHeaderSize = 12
	}
	chunkHeaderBuf := make([]byte, chunkHeaderSize)

	// Calculate max chunk size for buffer pre-allocation.
	//
	// This is only a capacity hint, but width and the channel list come from
	// the file, so the product can overflow or ask for an absurd allocation on
	// a hostile header. Compute in int64 and clamp: a chunk can never be
	// larger than the file that holds it.
	compression := h.Compression()
	linesPerChunk := compression.ScanlinesPerChunk()
	bytesPerLine := int64(0)
	for i := 0; i < cl.Len(); i++ {
		ch := cl.At(i)
		pixelsInChannel := int64((width + int(ch.XSampling) - 1) / int(ch.XSampling))
		bytesPerLine += pixelsInChannel * int64(ch.Type.Size())
	}
	chunkCap := bytesPerLine * int64(linesPerChunk)
	if chunkCap < 0 || chunkCap > f.size {
		chunkCap = f.size
	}
	if chunkCap < 0 {
		chunkCap = 0
	}

	return &ScanlineReader{
		file:           f,
		part:           part,
		header:         h,
		dataWindow:     dw,
		channelList:    cl,
		sortedChannels: sortedChannels,
		halfBuf:        halfBuf,
		chunkHeaderBuf: chunkHeaderBuf,
		chunkDataBuf:   make([]byte, 0, chunkCap),
	}, nil
}

// Header returns the header for this part.
func (r *ScanlineReader) Header() *Header {
	return r.header
}

// DataWindow returns the data window for this part.
// sampledRows counts how many of the scanlines in [y1, y2] a channel with the
// given ySampling actually stores.
//
// A channel with ySampling n holds a sample only on rows where y is a multiple
// of n, in the image's own coordinates (ISO/IEC OpenEXR file layout: a channel
// contains a sample at (px, py) only when px and py are multiples of its
// sampling factors). So a chunk's size depends on which rows it spans, not just
// how many, and the rows a chunk carries for one channel are not the rows it
// carries for another.
//
// This used to be ignored: every channel contributed a row for every scanline,
// so a file with ySampling above one had chunks the reference could not
// decompress at all — measured on a 16x16 fixture, none, rle, zips, zip and piz
// all produced files libOpenEXR refused, and pxr24 produced one it read with
// 359 of 384 samples wrong.
//
// The count itself is in internal/chunkgeom, where cmd/exrcheck uses it too.
func sampledRows(y1, y2, ySampling int) int {
	return chunkgeom.SampledRows(y1, y2, ySampling)
}

// storesRow reports whether a channel with the given ySampling holds a sample
// on image row y.
func storesRow(y, ySampling int) bool {
	return ySampling <= 1 || y%ySampling == 0
}

func (r *ScanlineReader) DataWindow() Box2i {
	return r.dataWindow
}

// SetFrameBuffer sets the frame buffer to read pixels into.
func (r *ScanlineReader) SetFrameBuffer(fb *FrameBuffer) {
	r.frameBuffer = fb

	// Pre-compute channel info with slice pointers to avoid map lookups in inner loop
	width := int(r.dataWindow.Width())
	r.cachedChannels = make([]channelInfo, 0, len(r.sortedChannels))
	for _, ch := range r.sortedChannels {
		pixelsInChannel := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		bytesInChannel := pixelsInChannel * ch.Type.Size()
		r.cachedChannels = append(r.cachedChannels, channelInfo{
			ch:              ch,
			slice:           fb.Get(ch.Name),
			pixelsInChannel: pixelsInChannel,
			bytesInChannel:  bytesInChannel,
		})
	}
}

// readChunkReuse reads a chunk using cached buffers to avoid allocation.
// Returns the y coordinate and a slice of the cached buffer containing the data.
func (r *ScanlineReader) readChunkReuse(chunkIndex int) (int32, []byte, error) {
	offsets := r.file.OffsetsRef(r.part)
	if chunkIndex < 0 || chunkIndex >= len(offsets) {
		return 0, nil, errors.New("exr: invalid chunk index")
	}

	offset := offsets[chunkIndex]

	// Multipart chunks have a 4-byte part number prefix before the header
	headerSize := int64(8)
	headerStart := 0
	if r.file.IsMultiPart() {
		headerSize = 12
		headerStart = 4 // skip part number
	}

	// Fast path: zero-copy with mmap
	if r.file.sliceReader != nil {
		// Get chunk header directly from mmap
		header := r.file.sliceReader.Slice(offset, headerSize)
		if header == nil {
			return 0, nil, errors.New("exr: failed to read chunk header")
		}

		y := int32(header[headerStart]) | int32(header[headerStart+1])<<8 |
			int32(header[headerStart+2])<<16 | int32(header[headerStart+3])<<24
		packedSize := int64(header[headerStart+4]) | int64(header[headerStart+5])<<8 |
			int64(header[headerStart+6])<<16 | int64(header[headerStart+7])<<24

		// Get chunk data directly from mmap (zero-copy!)
		data := r.file.sliceReader.Slice(offset+headerSize, packedSize)
		if data == nil {
			return 0, nil, errors.New("exr: failed to read chunk data")
		}

		return y, data, nil
	}

	// Read chunk header using cached buffer
	if _, err := r.file.reader.ReadAt(r.chunkHeaderBuf, offset); err != nil {
		return 0, nil, err
	}

	y := int32(r.chunkHeaderBuf[headerStart]) | int32(r.chunkHeaderBuf[headerStart+1])<<8 |
		int32(r.chunkHeaderBuf[headerStart+2])<<16 | int32(r.chunkHeaderBuf[headerStart+3])<<24
	packedSize := int(r.chunkHeaderBuf[headerStart+4]) | int(r.chunkHeaderBuf[headerStart+5])<<8 |
		int(r.chunkHeaderBuf[headerStart+6])<<16 | int(r.chunkHeaderBuf[headerStart+7])<<24

	// Validate before allocating. File.ReadChunk has always bounded this field;
	// this faster path is a duplicate that dropped the check, so a four-byte
	// header value could demand a 2 GiB allocation from a file far too small to
	// contain it.
	if err := r.file.validatePackedSize(packedSize, offset+headerSize); err != nil {
		return 0, nil, err
	}

	// Ensure chunkDataBuf has enough capacity
	if cap(r.chunkDataBuf) < packedSize {
		r.chunkDataBuf = make([]byte, packedSize)
	} else {
		r.chunkDataBuf = r.chunkDataBuf[:packedSize]
	}

	// Read chunk data into cached buffer
	if _, err := r.file.reader.ReadAt(r.chunkDataBuf, offset+headerSize); err != nil {
		return 0, nil, err
	}

	return y, r.chunkDataBuf, nil
}

// chunkInfo holds pre-read chunk data for parallel processing.
type chunkInfo struct {
	index    int
	chunkY   int32
	data     []byte // compressed data (copy, safe for parallel use)
	numLines int
}

// ReadPixels reads scanlines from y1 to y2 (inclusive) into the frame buffer.
func (r *ScanlineReader) ReadPixels(y1, y2 int) error {
	if r.frameBuffer == nil {
		return ErrNoFrameBuffer
	}

	minY := int(r.dataWindow.Min.Y)
	maxY := int(r.dataWindow.Max.Y)

	if y1 < minY || y2 > maxY || y1 > y2 {
		return ErrScanlineOutOfRange
	}

	// The frame buffer must be able to hold what is about to be written into
	// it. Checking here rather than row by row is the point: a buffer
	// allocated for the wrong window used to be found out one plane at a time,
	// after the writes had already run past the end of each.
	if err := r.frameBuffer.CheckCoverage(Box2i{
		Min: V2i{X: r.dataWindow.Min.X, Y: int32(y1)},
		Max: V2i{X: r.dataWindow.Max.X, Y: int32(y2)},
	}); err != nil {
		return err
	}

	comp := r.header.Compression()
	linesPerChunk := comp.ScanlinesPerChunk()

	// Calculate which chunks we need
	firstChunk := (y1 - minY) / linesPerChunk
	lastChunk := (y2 - minY) / linesPerChunk
	numChunks := lastChunk - firstChunk + 1

	// Check if we should use parallel processing
	// Skip parallel for CompressionNone - the work is trivial and parallel overhead dominates
	config := GetParallelConfig()
	numWorkers := effectiveWorkers(config)
	useParallel := numWorkers > 1 && numChunks >= config.GrainSize && comp != CompressionNone

	if !useParallel {
		// Sequential processing (original path)
		return r.readPixelsSequential(y1, y2)
	}

	// Parallel processing path
	return r.readPixelsParallel(firstChunk, lastChunk, minY, maxY, comp, linesPerChunk)
}

// readPixelsSequential is the original sequential implementation.
func (r *ScanlineReader) readPixelsSequential(y1, y2 int) error {
	minY := int(r.dataWindow.Min.Y)
	maxY := int(r.dataWindow.Max.Y)

	comp := r.header.Compression()
	linesPerChunk := comp.ScanlinesPerChunk()

	firstChunk := (y1 - minY) / linesPerChunk
	lastChunk := (y2 - minY) / linesPerChunk

	for chunkIdx := firstChunk; chunkIdx <= lastChunk; chunkIdx++ {
		chunkY, data, err := r.readChunkReuse(chunkIdx)
		if err != nil {
			return err
		}

		// Calculate actual number of lines in this chunk (may be fewer for last chunk)
		chunkStartY := minY + chunkIdx*linesPerChunk
		chunkEndY := chunkStartY + linesPerChunk - 1
		if chunkEndY > maxY {
			chunkEndY = maxY
		}
		numLinesInChunk := chunkEndY - chunkStartY + 1

		// Decompress the chunk data. A chunk that is not smaller than its
		// uncompressed size was stored raw by the writer (see
		// storeUncompressed); the size is the only signal for this.
		var decompressedData []byte
		// pooled says whether decompressedData came from getChunkOut and may be
		// returned to the pool. The two aliasing branches below hand back the
		// input chunk instead — r.chunkDataBuf, the reader's own reusable read
		// buffer, which the pool must never take ownership of.
		//
		// Honesty about how strong this guard is: no case was found where
		// omitting it corrupts anything today. getChunkOut reallocates whenever
		// the pooled buffer is too small, and in the one arrangement where it
		// would hand chunkDataBuf back, the input has already been inflated
		// into a different buffer, so writing over it is harmless. A mutation
		// removing the flag was written, could not be killed, and was deleted
		// rather than kept as an expectation that does not hold. The flag stays
		// because a pool owning a buffer another object also owns is wrong on
		// its face and one refactor away from being wrong in fact.
		pooled := true
		switch {
		case comp == CompressionNone:
			decompressedData = data
			pooled = false
		case r.chunkIsStoredRawAt(data, int(chunkY), numLinesInChunk, comp):
			decompressedData = data
			pooled = false
		case comp == CompressionRLE:
			decompressedData, err = r.decompressRLE(data, int(chunkY), numLinesInChunk)
			if err != nil {
				return err
			}
		case comp == CompressionZIPS || comp == CompressionZIP:
			decompressedData, err = r.decompressZIP(data, int(chunkY), numLinesInChunk)
			if err != nil {
				return err
			}
		case comp == CompressionPIZ:
			decompressedData, err = r.decompressPIZ(data, int(chunkY), numLinesInChunk)
			if err != nil {
				return err
			}
		case comp == CompressionPXR24:
			decompressedData, err = r.decompressPXR24(data, int(chunkY), numLinesInChunk)
			if err != nil {
				return err
			}
		case comp == CompressionB44 || comp == CompressionB44A:
			decompressedData, err = r.decompressB44(data, numLinesInChunk)
			if err != nil {
				return err
			}
		case comp == CompressionDWAA || comp == CompressionDWAB:
			decompressedData, err = r.decompressDWA(data, chunkStartY, numLinesInChunk)
			if err != nil {
				return err
			}
		case comp == CompressionHTJ2K256 || comp == CompressionHTJ2K32:
			decompressedData, err = r.decompressHTJ2K(data, numLinesInChunk)
			if err != nil {
				return err
			}
		default:
			return errors.New("exr: compression not yet implemented: " + comp.String())
		}

		err = r.decodeUncompressedChunk(int(chunkY), decompressedData)
		// After the decode, never before: decodeUncompressedChunk copies the
		// rows out, and releasing first would let the next chunk overwrite the
		// buffer mid-copy. The parallel path carries the same ordering and
		// mutation 66 guards it there.
		if pooled {
			releaseChunkOut(decompressedData)
		}

		if err != nil {
			return err
		}
	}

	return nil
}

// readPixelsParallel processes chunks in parallel.
func (r *ScanlineReader) readPixelsParallel(firstChunk, lastChunk, minY, maxY int, comp Compression, linesPerChunk int) error {
	numChunks := lastChunk - firstChunk + 1

	// Phase 1: Read all chunk data sequentially (I/O bound)
	chunks := make([]chunkInfo, numChunks)
	for i := 0; i < numChunks; i++ {
		chunkIdx := firstChunk + i
		chunkY, data, err := r.readChunkReuse(chunkIdx)
		if err != nil {
			return err
		}

		// Calculate number of lines in this chunk
		chunkStartY := minY + chunkIdx*linesPerChunk
		chunkEndY := chunkStartY + linesPerChunk - 1
		if chunkEndY > maxY {
			chunkEndY = maxY
		}

		// Make a copy of the data for parallel processing
		dataCopy := make([]byte, len(data))
		copy(dataCopy, data)

		chunks[i] = chunkInfo{
			index:    chunkIdx,
			chunkY:   chunkY,
			data:     dataCopy,
			numLines: chunkEndY - chunkStartY + 1,
		}
	}

	// Phase 2: Decompress and decode chunks in parallel (CPU bound)
	var mu sync.Mutex
	var firstErr error

	err := ParallelForWithError(numChunks, func(i int) error {
		chunk := &chunks[i]

		// Decompress the chunk data
		decompressedData, err := r.decompressChunk(chunk.data, int(chunk.chunkY), chunk.numLines, comp)
		if err != nil {
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			return err
		}

		// Decode into framebuffer - each chunk writes to different scanlines, so no conflict
		defer releaseChunkOut(decompressedData)
		if err := r.decodeUncompressedChunkParallel(int(chunk.chunkY), decompressedData); err != nil {
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			return err
		}

		return nil
	})

	if err != nil {
		return err
	}
	return firstErr
}

// chunkIsStoredRaw reports whether a chunk was written uncompressed because
// compressing it would not have made it smaller. OpenEXR signals this only by
// the chunk's size: a reader must treat any chunk that is not smaller than the
// uncompressed chunk size as raw pixel data. See storeUncompressed.
func (r *ScanlineReader) chunkIsStoredRawAt(data []byte, startY, numLines int, comp Compression) bool {
	if comp == CompressionNone {
		return false
	}
	return len(data) >= r.calculateChunkSizeAt(startY, numLines)
}

// decompressChunk decompresses a chunk based on compression type.
// This is a thread-safe version that doesn't use shared reader buffers.
// chunkOutPool holds decompression destination buffers.
//
// Every branch of decompressChunk allocates its result fresh, and for a
// 720x576 four-channel half image that is 3.3 MB per read — measured at 46% of
// the read's allocations, which drives the GC page churn that showed up as 21%
// of the CPU profile in runtime.madvise. The buffers are the same size on every
// chunk of a part, so they pool perfectly.
//
// The contract is explicit because getting it wrong is silent corruption: a
// caller must release the buffer only after it has finished decoding from it,
// and must not retain the slice afterwards. Both callers do exactly that, and
// the conformance gate is what says the samples did not change.
var chunkOutPool = sync.Pool{New: func() any { s := make([]byte, 0); return &s }}

// getChunkOut returns a buffer of exactly n bytes from the pool.
func getChunkOut(n int) []byte {
	p := chunkOutPool.Get().(*[]byte)
	if cap(*p) < n {
		*p = make([]byte, n)
	}
	return (*p)[:n]
}

// releaseChunkOut returns a buffer taken from getChunkOut. Passing a slice that
// did not come from there is harmless; passing one still in use is not.
func releaseChunkOut(b []byte) {
	if cap(b) == 0 {
		return
	}
	b = b[:0]
	chunkOutPool.Put(&b)
}

func (r *ScanlineReader) decompressChunk(data []byte, startY, numLines int, comp Compression) ([]byte, error) {
	if r.chunkIsStoredRawAt(data, startY, numLines, comp) {
		result := getChunkOut(len(data))
		copy(result, data)
		return result, nil
	}

	switch comp {
	case CompressionNone:
		// Make a copy since caller might modify
		result := getChunkOut(len(data))
		copy(result, data)
		return result, nil
	case CompressionRLE:
		return r.decompressRLE(data, startY, numLines)
	case CompressionZIPS, CompressionZIP:
		return r.decompressZIP(data, startY, numLines)
	case CompressionPIZ:
		return r.decompressPIZ(data, startY, numLines)
	case CompressionPXR24:
		return r.decompressPXR24(data, startY, numLines)
	case CompressionB44, CompressionB44A:
		return r.decompressB44(data, numLines)
	case CompressionDWAA, CompressionDWAB:
		return r.decompressDWA(data, startY, numLines)
	case CompressionHTJ2K256, CompressionHTJ2K32:
		return r.decompressHTJ2K(data, numLines)
	default:
		return nil, errors.New("exr: compression not yet implemented: " + comp.String())
	}
}

// decodeUncompressedChunkParallel is a thread-safe version of decodeUncompressedChunk.
// It uses pre-computed channel info from SetFrameBuffer for performance.
func (r *ScanlineReader) decodeUncompressedChunkParallel(chunkY int, data []byte) error {
	if len(data) == 0 {
		return nil
	}

	minY := int(r.dataWindow.Min.Y)
	maxY := int(r.dataWindow.Max.Y)

	comp := r.header.Compression()
	linesPerChunk := comp.ScanlinesPerChunk()
	numLines := linesPerChunk
	if chunkY+numLines-1 > maxY {
		numLines = maxY - chunkY + 1
	}

	// Use pre-computed channel info (cached at SetFrameBuffer time)
	channelInfos := r.cachedChannels
	pos := 0

	for lineIdx := 0; lineIdx < numLines; lineIdx++ {
		y := chunkY + lineIdx
		if y < minY || y > maxY {
			continue
		}

		// Map from absolute data window coordinates to buffer-relative coordinates.
		// The framebuffer is allocated for the data window dimensions, so pixel
		// (minX, minY) maps to buffer position (0, 0).
		// The frame buffer is addressed in the data window's own coordinates,
		// so the row index is the image row. Subtracting minY here was right
		// while Slice carried a biased base and is wrong now that it carries
		// the origin instead.
		bufY := y

		for i := range channelInfos {
			ci := &channelInfos[i]
			// A channel with ySampling above one carries no row here, and the
			// chunk does not contain one: skipping the bytes as well as the
			// write is what keeps the position in step.
			if !storesRow(y, int(ci.ch.YSampling)) {
				continue
			}
			if ci.slice == nil {
				pos += ci.bytesInChannel
				continue
			}

			if pos+ci.bytesInChannel > len(data) {
				return errors.New("exr: truncated chunk data")
			}

			switch ci.ch.Type {
			case PixelTypeHalf:
				ci.slice.WriteRowHalfBytes(bufY, data[pos:pos+ci.bytesInChannel], 0, ci.pixelsInChannel)
			case PixelTypeFloat:
				ci.slice.WriteRowFloat(bufY, data[pos:pos+ci.bytesInChannel], 0, ci.pixelsInChannel)
			case PixelTypeUint:
				ci.slice.WriteRowUint(bufY, data[pos:pos+ci.bytesInChannel], 0, ci.pixelsInChannel)
			}
			pos += ci.bytesInChannel
		}
	}

	return nil
}

// decodeUncompressedChunk decodes an uncompressed chunk containing one or more scanlines.
// The chunkY parameter is the first scanline Y coordinate in the chunk.
// The data contains numLines scanlines.
func (r *ScanlineReader) decodeUncompressedChunk(chunkY int, data []byte) error {
	if len(data) == 0 {
		return nil // Empty chunk, nothing to decode
	}

	minY := int(r.dataWindow.Min.Y)
	maxY := int(r.dataWindow.Max.Y)

	// Calculate how many lines are in this chunk
	compression := r.header.Compression()
	linesPerChunk := compression.ScanlinesPerChunk()
	numLines := linesPerChunk
	if chunkY+numLines-1 > maxY {
		numLines = maxY - chunkY + 1
	}

	// Use pre-computed channel info (cached at SetFrameBuffer time)
	channelInfos := r.cachedChannels
	pos := 0

	// Process all scanlines in this chunk
	for lineIdx := 0; lineIdx < numLines; lineIdx++ {
		y := chunkY + lineIdx
		if y < minY || y > maxY {
			continue
		}

		// Map from absolute data window coordinates to buffer-relative coordinates.
		// The framebuffer is allocated for the data window dimensions, so pixel
		// (minX, minY) maps to buffer position (0, 0).
		// The frame buffer is addressed in the data window's own coordinates,
		// so the row index is the image row. Subtracting minY here was right
		// while Slice carried a biased base and is wrong now that it carries
		// the origin instead.
		bufY := y

		for i := range channelInfos {
			ci := &channelInfos[i]
			// A channel with ySampling above one carries no row here, and the
			// chunk does not contain one: skipping the bytes as well as the
			// write is what keeps the position in step.
			if !storesRow(y, int(ci.ch.YSampling)) {
				continue
			}
			if ci.slice == nil {
				pos += ci.bytesInChannel
				continue
			}

			if pos+ci.bytesInChannel > len(data) {
				return errors.New("exr: truncated chunk data")
			}

			switch ci.ch.Type {
			case PixelTypeHalf:
				ci.slice.WriteRowHalfBytes(bufY, data[pos:pos+ci.bytesInChannel], 0, ci.pixelsInChannel)
			case PixelTypeFloat:
				ci.slice.WriteRowFloat(bufY, data[pos:pos+ci.bytesInChannel], 0, ci.pixelsInChannel)
			case PixelTypeUint:
				ci.slice.WriteRowUint(bufY, data[pos:pos+ci.bytesInChannel], 0, ci.pixelsInChannel)
			}
			pos += ci.bytesInChannel
		}
	}

	return nil
}

// calculateChunkSize calculates the uncompressed size of a chunk starting at
// the data window's first row.
//
// It is the whole-file case and is what the raw-storage check wants. A chunk
// elsewhere in the file may hold a different number of rows for a subsampled
// channel, which calculateChunkSizeAt accounts for.
func (r *ScanlineReader) calculateChunkSize(numLines int) int {
	return r.calculateChunkSizeAt(int(r.dataWindow.Min.Y), numLines)
}

// calculateChunkSizeAt is calculateChunkSize for a chunk beginning at row y1.
//
// The start matters once a channel is subsampled vertically: such a channel
// stores a row only where y is a multiple of its ySampling, so two chunks of
// the same height can hold different numbers of its rows.
func (r *ScanlineReader) calculateChunkSizeAt(y1, numLines int) int {
	width := int(r.dataWindow.Width())
	total := 0
	for i := 0; i < r.channelList.Len(); i++ {
		ch := r.channelList.At(i)
		pixelsInChannel := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		total += pixelsInChannel * ch.Type.Size() *
			sampledRows(y1, y1+numLines-1, int(ch.YSampling))
	}
	return total
}

// decompressRLE decompresses RLE-compressed chunk data.
// The OpenEXR RLE pipeline is: RLE decompress -> reverse predictor ->
// undo byte reordering, mirroring compressRLE.
func (r *ScanlineReader) decompressRLE(data []byte, startY, numLines int) ([]byte, error) {
	expectedSize := r.calculateChunkSizeAt(startY, numLines)

	// RLE decompress
	decompressed, err := compression.RLEDecompress(data, expectedSize)
	if err != nil {
		return nil, err
	}

	// Reverse the predictor, then undo the byte reordering.
	output := make([]byte, expectedSize)
	predictor.ReconstructBytes(output, decompressed)

	return output, nil
}

// decompressZIP decompresses ZIP/ZIPS-compressed chunk data.
// The OpenEXR ZIP pipeline is: zlib decompress -> deinterleave -> reverse predictor
// This function is thread-safe and can be called from multiple goroutines.
// It also detects and records the FLEVEL from the compressed data for deterministic round-trip.
func (r *ScanlineReader) decompressZIP(data []byte, startY, numLines int) ([]byte, error) {
	expectedSize := r.calculateChunkSizeAt(startY, numLines)

	// Detect FLEVEL from compressed data for deterministic round-trip
	// Use sync.Once to ensure thread-safe detection (first detection wins)
	r.flevelOnce.Do(func() {
		if flevel, ok := compression.DetectZlibFLevel(data); ok {
			r.header.SetDetectedFLevel(flevel)
		}
	})

	// Get pooled buffer for decompression (thread-safe)
	buf := zipDecompressBufPool.Get().(*zipDecompressBuf)
	defer zipDecompressBufPool.Put(buf)

	// Ensure buffer is large enough
	if cap(buf.data) < expectedSize {
		buf.data = make([]byte, expectedSize)
	} else {
		buf.data = buf.data[:expectedSize]
	}

	// zlib decompress into pooled buffer
	if err := compression.ZIPDecompressTo(buf.data, data); err != nil {
		return nil, err
	}

	// Use optimized combined deinterleave + predictor decode
	output := getChunkOut(expectedSize)
	predictor.ReconstructBytes(output, buf.data)

	return output, nil
}

// decompressPIZ decompresses PIZ-compressed chunk data.
// PIZ uses wavelet transform + Huffman coding on 16-bit data.
// For 32-bit types (float, uint), each value becomes two 16-bit samples.
//
// This uses channel-aware decompression matching the C++ OpenEXR reference:
// data is decompressed to channel-contiguous format (each channel's data for
// all lines contiguous), then rearranged back to per-scanline interleaved format
// that decodeUncompressedChunk expects.
func (r *ScanlineReader) decompressPIZ(data []byte, startY, numLines int) ([]byte, error) {
	width := int(r.dataWindow.Width())

	// Build channel info sorted by name (EXR channel order).
	sortedChannels := r.channelList.SortedByName()
	pizChannels := make([]compression.PIZChannel, len(sortedChannels))
	for i, ch := range sortedChannels {
		chWidth := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		size := 1 // half
		if ch.Type == PixelTypeFloat || ch.Type == PixelTypeUint {
			size = 2
		}
		pizChannels[i] = compression.PIZChannel{
			Size: size,
			NX:   chWidth,
			NY:   sampledRows(startY, startY+numLines-1, int(ch.YSampling)),
		}
	}

	// Check for passthrough: when PIZ compression produces output >= input size,
	// C++ stores the data uncompressed in per-scanline interleaved format.
	expectedSize := r.calculateChunkSizeAt(startY, numLines)
	if len(data) == expectedSize {
		result := make([]byte, len(data))
		copy(result, data)
		return result, nil
	}

	// Decompress with channel-aware wavelet (returns channel-contiguous bytes).
	channelData, err := compression.PIZDecompressBytesChannels(data, pizChannels)
	if err != nil {
		return nil, err
	}

	// Rearrange from channel-contiguous to per-scanline interleaved.
	return pizChannelContiguousToScanline(channelData, sortedChannels, width, startY, numLines)
}

// pizChannelRows says where one channel's rows are in a PIZ chunk.
type pizChannelRows struct {
	bytesPerRow int
	ySampling   int
	// offset is where the channel's next row is in the channel-contiguous
	// form. It starts at the channel's first row and moves on as rows are
	// copied.
	offset int
}

// pizChunkLayout works out, for a chunk of numLines scanlines whose first is
// image row startY, where each channel's rows begin in the channel-contiguous
// form and how many bytes the chunk's samples take in all.
//
// The chunk's first row matters because a channel with ySampling above 1 has a
// row only where y is a multiple of it. Such a channel has fewer rows in the
// chunk than the chunk has scanlines, and how many depends on where the chunk
// starts.
func pizChunkLayout(channels []Channel, width, startY, numLines int) ([]pizChannelRows, int) {
	rows := make([]pizChannelRows, len(channels))
	total := 0
	for i, ch := range channels {
		chWidth := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		bytesPerRow := chWidth * ch.Type.Size()
		rows[i] = pizChannelRows{
			bytesPerRow: bytesPerRow,
			ySampling:   int(ch.YSampling),
			offset:      total,
		}
		total += bytesPerRow * sampledRows(startY, startY+numLines-1, int(ch.YSampling))
	}
	return rows, total
}

// pizChannelContiguousToScanline rearranges PIZ channel-contiguous byte data
// to per-scanline interleaved format. In channel-contiguous format, all data
// for channel 0 (all lines) comes first, then channel 1, etc. In per-scanline
// format, each scanline has: [chan0 bytes] [chan1 bytes] [chan2 bytes], and a
// channel is in a scanline only if it has a row there (see storesRow).
//
// This used to give every channel a row on every scanline. With a ySampling
// above 1 the data was then shorter than the size worked out for it, and the
// function returned it as it stood, in channel order, for the caller to read
// as scanlines: wrong samples for most of the image and no error. Data of any
// size but the right one is an error now. It can only mean the caller's
// account of the chunk and this one disagree, and there is no arrangement of
// such bytes that is right.
func pizChannelContiguousToScanline(data []byte, channels []Channel, width, startY, numLines int) ([]byte, error) {
	rows, total := pizChunkLayout(channels, width, startY, numLines)
	if len(data) != total {
		return nil, fmt.Errorf("%w: PIZ chunk at row %d decoded to %d bytes and its channels hold %d",
			ErrInvalidChunkSize, startY, len(data), total)
	}

	result := make([]byte, total)
	dstPos := 0
	for y := startY; y < startY+numLines; y++ {
		for i := range rows {
			r := &rows[i]
			if !storesRow(y, r.ySampling) {
				continue
			}
			copy(result[dstPos:dstPos+r.bytesPerRow], data[r.offset:r.offset+r.bytesPerRow])
			r.offset += r.bytesPerRow
			dstPos += r.bytesPerRow
		}
	}

	return result, nil
}

// decompressPXR24 decompresses PXR24-compressed chunk data.
// PXR24 uses 24-bit float representation with zlib compression.
func (r *ScanlineReader) decompressPXR24(data []byte, startY, numLines int) ([]byte, error) {
	width := int(r.dataWindow.Width())
	expectedSize := r.calculateChunkSizeAt(startY, numLines)

	// Build channel info - channels are sorted by name in the file
	sortedChannels := r.channelList.SortedByName()

	channels := make([]compression.ChannelInfo, len(sortedChannels))
	for i, ch := range sortedChannels {
		chWidth := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		var pxrType int
		switch ch.Type {
		case PixelTypeUint:
			pxrType = 0 // pxr24PixelTypeUint
		case PixelTypeHalf:
			pxrType = 1 // pxr24PixelTypeHalf
		case PixelTypeFloat:
			pxrType = 2 // pxr24PixelTypeFloat
		}
		channels[i] = compression.ChannelInfo{
			Type:      pxrType,
			Width:     chWidth,
			Height:    sampledRows(startY, startY+numLines-1, int(ch.YSampling)),
			YSampling: int(ch.YSampling),
			FirstY:    startY,
		}
	}

	return compression.PXR24Decompress(data, channels, width, numLines, expectedSize)
}

// ScanlineWriter writes scanline images to an EXR file.
type ScanlineWriter struct {
	writer      *Writer
	header      *Header
	frameBuffer *FrameBuffer
	htj2kEnc    *compression.HTJ2KEncodeOptions
	dataWindow  Box2i
	channelList *ChannelList
	currentY    int32
}

// NewScanlineWriter creates a writer for a scanline image.
func NewScanlineWriter(w io.WriteSeeker, h *Header) (*ScanlineWriter, error) {
	if h.IsTiled() {
		return nil, errors.New("exr: cannot use ScanlineWriter for tiled images")
	}

	writer, err := NewWriter(w, h)
	if err != nil {
		return nil, err
	}

	return &ScanlineWriter{
		writer:      writer,
		header:      h,
		dataWindow:  h.DataWindow(),
		channelList: h.Channels(),
		currentY:    h.DataWindow().Min.Y,
	}, nil
}

// Header returns the header for this file.
func (w *ScanlineWriter) Header() *Header {
	return w.header
}

// SetFrameBuffer sets the frame buffer to write pixels from.
func (w *ScanlineWriter) SetFrameBuffer(fb *FrameBuffer) {
	w.frameBuffer = fb
}

// writeChunkInfo holds data for a chunk to be written.
type writeChunkInfo struct {
	chunkStart int
	chunkEnd   int
	rawData    []byte // uncompressed pixel data
	compressed []byte // compressed data (filled during compression phase)
	err        error  // any error during compression
}

// WritePixels writes scanlines from y1 to y2 (inclusive) from the frame buffer.
func (w *ScanlineWriter) WritePixels(y1, y2 int) error {
	if w.frameBuffer == nil {
		return ErrNoFrameBuffer
	}

	minY := int(w.dataWindow.Min.Y)
	maxY := int(w.dataWindow.Max.Y)

	if y1 < minY || y2 > maxY || y1 > y2 {
		return ErrScanlineOutOfRange
	}

	// RANDOM_Y is a tiled-only order. The reference's own enum says so —
	// ImfLineOrder.h: "only for tiled files; tiles are written in random
	// order" — and there is no way to express it for scanlines, which are
	// chunks of consecutive rows. It used to be accepted and written as
	// increasing, producing a file whose header claimed something the format
	// does not allow.
	if w.header.LineOrder() == LineOrderRandom {
		return fmt.Errorf("exr: lineOrder RANDOM_Y is only for tiled files "+
			"(ImfLineOrder.h: %q); a scanline part must be INCREASING_Y or DECREASING_Y",
			"only for tiled files; tiles are written in random order")
	}

	// The same check the reader makes, for the same reason: a frame buffer
	// that does not cover these rows would otherwise be read past its end and
	// the file written from whatever followed it.
	if err := w.frameBuffer.CheckCoverage(Box2i{
		Min: V2i{X: w.dataWindow.Min.X, Y: int32(y1)},
		Max: V2i{X: w.dataWindow.Max.X, Y: int32(y2)},
	}); err != nil {
		return err
	}

	comp := w.header.Compression()
	linesPerChunk := comp.ScanlinesPerChunk()

	// Calculate number of chunks
	numChunks := 0
	for y := y1; y <= y2; {
		chunkEnd := y + linesPerChunk - 1
		if chunkEnd > y2 {
			chunkEnd = y2
		}
		if chunkEnd > maxY {
			chunkEnd = maxY
		}
		numChunks++
		y = chunkEnd + 1
	}

	// Check if we should use parallel processing
	config := GetParallelConfig()
	numWorkers := effectiveWorkers(config)
	useParallel := numWorkers > 1 && numChunks >= config.GrainSize

	// A decreasing-order file has to be emitted back to front, which means
	// every chunk must exist before any is written. The collect-then-write
	// path already works that way, so it serves both orders; the sequential
	// path streams chunk by chunk and cannot.
	if !useParallel && w.header.LineOrder() != LineOrderDecreasing {
		// Sequential processing (original path)
		return w.writePixelsSequential(y1, y2)
	}

	// Parallel processing path
	return w.writePixelsParallel(y1, y2, minY, maxY, comp, linesPerChunk, numChunks)
}

// storeUncompressed implements OpenEXR's rule that a chunk whose compressed
// form is not smaller than its raw form is written uncompressed instead
// (ImfOutputFile.cpp: "if (compSize < dataSize)"). Readers detect this purely
// by size, so a writer that emits an oversized compressed chunk produces a
// file that conforming readers silently misinterpret as raw pixel data.
//
// The rule is unconditional in the reference — it applies to lossy codecs too,
// and files written by OpenImageIO confirm it: a 4x4 float B44 or DWAA chunk is
// stored raw because neither codec shrinks it. Exempting lossy codecs here
// would make those files unreadable.
//
// Because go-openexr always builds chunks in little-endian XDR order, the raw
// buffer can be written as-is; no native-to-Xdr conversion is needed.
func storeUncompressed(compressed, raw []byte, comp Compression) []byte {
	if comp == CompressionNone {
		return compressed
	}
	if len(compressed) >= len(raw) {
		return raw
	}
	return compressed
}

// writePixelsSequential is the original sequential implementation.
func (w *ScanlineWriter) writePixelsSequential(y1, y2 int) error {
	maxY := int(w.dataWindow.Max.Y)

	comp := w.header.Compression()
	linesPerChunk := comp.ScanlinesPerChunk()

	for y := y1; y <= y2; {
		chunkStart := y
		chunkEnd := chunkStart + linesPerChunk - 1
		if chunkEnd > y2 {
			chunkEnd = y2
		}
		if chunkEnd > maxY {
			chunkEnd = maxY
		}

		var data []byte
		var err error

		rawData, err := w.encodeUncompressedChunk(chunkStart, chunkEnd)
		if err != nil {
			return err
		}

		switch comp {
		case CompressionNone:
			data = rawData
		case CompressionRLE:
			data = w.compressRLE(rawData)
		case CompressionZIPS, CompressionZIP:
			data, err = w.compressZIP(rawData)
			if err != nil {
				return err
			}
		case CompressionPIZ:
			numLines := chunkEnd - chunkStart + 1
			data, err = w.compressPIZ(rawData, chunkStart, numLines)
			if err != nil {
				return err
			}
		case CompressionPXR24:
			numLines := chunkEnd - chunkStart + 1
			data, err = w.compressPXR24(rawData, chunkStart, numLines)
			if err != nil {
				return err
			}
		case CompressionB44:
			numLines := chunkEnd - chunkStart + 1
			data, err = w.compressB44(rawData, numLines, false)
			if err != nil {
				return err
			}
		case CompressionB44A:
			numLines := chunkEnd - chunkStart + 1
			data, err = w.compressB44(rawData, numLines, true)
			if err != nil {
				return err
			}
		case CompressionDWAA, CompressionDWAB:
			numLines := chunkEnd - chunkStart + 1
			data, err = w.compressDWA(rawData, chunkStart, numLines)
			if err != nil {
				return err
			}
		case CompressionHTJ2K256, CompressionHTJ2K32:
			// Both HTJ2K codecs use the same 128x32 code-blocks; they differ
			// only in scanlines per chunk, which ScanlinesPerChunk supplies.
			numLines := chunkEnd - chunkStart + 1
			data, err = w.compressHTJ2K(rawData, numLines, 128)
			if err != nil {
				return err
			}
		default:
			return errors.New("exr: compression not yet implemented: " + comp.String())
		}

		if err != nil {
			return err
		}

		data = storeUncompressed(data, rawData, comp)

		writeErr := w.writer.WriteChunk(int32(chunkStart), data)
		// After the write, never before: storeUncompressed may have returned
		// rawData itself as the payload, and WriteChunk is what consumes it.
		// It writes the bytes straight out and keeps only an offset, so nothing
		// holds either slice once it returns.
		releaseChunkOut(rawData)
		if writeErr != nil {
			return writeErr
		}

		y = chunkEnd + 1
	}

	return nil
}

// writePixelsParallel processes chunks with parallel compression.
func (w *ScanlineWriter) writePixelsParallel(y1, y2, minY, maxY int, comp Compression, linesPerChunk, numChunks int) error {
	// Phase 1: Calculate chunk boundaries and encode raw data
	// (encoding can be parallel since each chunk reads from different scanlines)
	chunks := make([]writeChunkInfo, numChunks)
	y := y1
	for i := 0; i < numChunks; i++ {
		chunkStart := y
		chunkEnd := chunkStart + linesPerChunk - 1
		if chunkEnd > y2 {
			chunkEnd = y2
		}
		if chunkEnd > maxY {
			chunkEnd = maxY
		}
		chunks[i] = writeChunkInfo{
			chunkStart: chunkStart,
			chunkEnd:   chunkEnd,
		}
		y = chunkEnd + 1
	}

	// Phase 2: Encode raw chunks in parallel (each reads from different scanlines)
	err := ParallelForWithError(numChunks, func(i int) error {
		rawData, err := w.encodeUncompressedChunk(chunks[i].chunkStart, chunks[i].chunkEnd)
		if err != nil {
			chunks[i].err = err
			return err
		}
		chunks[i].rawData = rawData
		return nil
	})
	if err != nil {
		return err
	}

	// Phase 3: Compress chunks in parallel (CPU bound)
	err = ParallelForWithError(numChunks, func(i int) error {
		chunk := &chunks[i]
		numLines := chunk.chunkEnd - chunk.chunkStart + 1

		var compressed []byte
		var compErr error

		switch comp {
		case CompressionNone:
			compressed = chunk.rawData
		case CompressionRLE:
			compressed = w.compressRLE(chunk.rawData)
		case CompressionZIPS, CompressionZIP:
			compressed, compErr = w.compressZIP(chunk.rawData)
		case CompressionPIZ:
			compressed, compErr = w.compressPIZ(chunk.rawData, chunk.chunkStart, numLines)
		case CompressionPXR24:
			compressed, compErr = w.compressPXR24(chunk.rawData, chunk.chunkStart, numLines)
		case CompressionB44:
			compressed, compErr = w.compressB44(chunk.rawData, numLines, false)
		case CompressionB44A:
			compressed, compErr = w.compressB44(chunk.rawData, numLines, true)
		case CompressionDWAA, CompressionDWAB:
			compressed, compErr = w.compressDWA(chunk.rawData, chunk.chunkStart, numLines)
		case CompressionHTJ2K256, CompressionHTJ2K32:
			compressed, compErr = w.compressHTJ2K(chunk.rawData, numLines, 128)
		default:
			compErr = errors.New("exr: compression not yet implemented: " + comp.String())
		}

		if compErr != nil {
			chunk.err = compErr
			return compErr
		}
		chunk.compressed = storeUncompressed(compressed, chunk.rawData, comp)
		return nil
	})
	if err != nil {
		return err
	}

	// Phase 4: write the chunks, in the order the header promises.
	//
	// DECREASING_Y means the first scan line in the file has the highest y
	// (ImfLineOrder.h), so the chunks go out back to front. The offset table
	// stays ordered by increasing y either way — it is what a reader seeks
	// with — which is why the slot is stated rather than taken from arrival
	// order.
	//
	// This was ignored: the order was declared in the header and every file
	// was written ascending, so a reader streaming the file rather than
	// seeking through the table got the rows in the opposite order to the one
	// the header promised.
	decreasing := w.header.LineOrder() == LineOrderDecreasing
	for n := 0; n < numChunks; n++ {
		i := n
		if decreasing {
			i = numChunks - 1 - n
		}
		chunk := &chunks[i]
		if chunk.err != nil {
			return chunk.err
		}
		idx := (chunk.chunkStart - int(w.dataWindow.Min.Y)) / comp.ScanlinesPerChunk()
		writeErr := w.writer.WriteChunkPartAt(0, idx, int32(chunk.chunkStart), chunk.compressed)
		// After the write, for the same reason the sequential path releases
		// after its write: chunk.compressed may be chunk.rawData itself when
		// compression did not shrink the data, and WriteChunkPartAt is what
		// consumes it. Doing this here rather than at the end of the
		// compression phase is also what keeps the pool from being handed a
		// buffer that a later chunk in this loop still refers to.
		releaseChunkOut(chunk.rawData)
		chunk.rawData = nil
		if writeErr != nil {
			return writeErr
		}
	}

	return nil
}

// encodeUncompressedChunk encodes scanlines as uncompressed data.
func (w *ScanlineWriter) encodeUncompressedChunk(y1, y2 int) ([]byte, error) {
	width := int(w.dataWindow.Width())

	// Calculate buffer size
	bufSize := 0
	for i := 0; i < w.channelList.Len(); i++ {
		ch := w.channelList.At(i)
		pixelsInChannel := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		bufSize += pixelsInChannel * ch.Type.Size() * sampledRows(y1, y2, int(ch.YSampling))
	}

	// Allocate output buffer directly
	// Pooled: this was allocated per chunk and measured at 50% of the write
	// path's allocations. Ownership passes to the caller, which releases it
	// after WriteChunk — not before, because storeUncompressed may hand this
	// very buffer back as the chunk payload when compression did not shrink it.
	output := getChunkOut(bufSize)

	// Channels should be sorted by name
	sortedChannels := w.channelList.SortedByName()

	// Pre-allocate buffer for half conversion
	halfBuf := make([]uint16, width)

	pos := 0 // Current position in output

	for y := y1; y <= y2; y++ {
		// Map from absolute data window coordinates to buffer-relative coordinates.
		// The framebuffer is allocated for the data window dimensions, so pixel
		// (minX, minY) maps to buffer position (0, 0).
		// The frame buffer is addressed in the data window's own coordinates,
		// so the row index is the image row. Subtracting minY here was right
		// while Slice carried a biased base and is wrong now that it carries
		// the origin instead.
		bufY := y

		for _, ch := range sortedChannels {
			// A channel with ySampling above one contributes nothing on the
			// rows it does not sample; the chunk simply does not carry them.
			if !storesRow(y, int(ch.YSampling)) {
				continue
			}
			pixelsInChannel := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
			bytesInChannel := pixelsInChannel * ch.Type.Size()

			slice := w.frameBuffer.Get(ch.Name)
			if slice == nil {
				// Write zeros for missing channel
				for i := 0; i < bytesInChannel; i++ {
					output[pos+i] = 0
				}
				pos += bytesInChannel
				continue
			}

			// Use optimized bulk row operations
			switch ch.Type {
			case PixelTypeHalf:
				slice.ReadRowHalf(bufY, halfBuf, 0, pixelsInChannel)
				// Convert uint16 to bytes
				for i := 0; i < pixelsInChannel; i++ {
					output[pos] = byte(halfBuf[i])
					output[pos+1] = byte(halfBuf[i] >> 8)
					pos += 2
				}

			case PixelTypeFloat:
				slice.ReadRowFloat(bufY, output[pos:pos+bytesInChannel], 0, pixelsInChannel)
				pos += bytesInChannel

			case PixelTypeUint:
				slice.ReadRowUint(bufY, output[pos:pos+bytesInChannel], 0, pixelsInChannel)
				pos += bytesInChannel
			}
		}
	}

	return output, nil
}

// compressRLE compresses chunk data using RLE.
// The OpenEXR RLE pipeline is: reorder bytes -> apply predictor -> RLE compress.
// ImfRleCompressor applies the same two pre-passes as ImfZipCompressor; only
// the entropy coder differs.
func (w *ScanlineWriter) compressRLE(data []byte) []byte {
	scratch := make([]byte, len(data))
	predictor.DeconstructBytes(scratch, data)

	return compression.RLECompress(scratch)
}

// compressZIP compresses chunk data using ZIP.
// The OpenEXR ZIP pipeline is: reorder bytes -> apply predictor -> zlib compress.
// Uses the compression level from the header for deterministic round-trip.
func (w *ScanlineWriter) compressZIP(data []byte) ([]byte, error) {
	// Reorder into [even | odd] halves, then predict over the reordered
	// stream (see predictor.DeconstructBytes for why the order matters).
	//
	// The scratch buffer is pooled: it was allocated per chunk and measured at
	// 48% of the write path's allocations. It cannot escape — ZIPCompressLevel
	// only writes it into a zlib writer and returns a separate slice — so
	// releasing it on return is unconditional, with none of the provenance
	// question the read path's aliasing branches raise.
	scratch := getChunkOut(len(data))
	defer releaseChunkOut(scratch)
	predictor.DeconstructBytes(scratch, data)

	// zlib compress with configured level
	level := w.header.ZIPLevel()
	return compression.ZIPCompressLevel(scratch, level)
}

// compressPIZ compresses chunk data using PIZ.
// PIZ uses wavelet transform + Huffman coding on 16-bit data.
// For 32-bit types (float, uint), each value becomes two 16-bit samples.
//
// This uses channel-aware compression matching the C++ OpenEXR reference:
// per-scanline data is rearranged to channel-contiguous format, then compressed
// with the wavelet applied per channel using strides for multi-byte types.
func (w *ScanlineWriter) compressPIZ(data []byte, startY, numLines int) ([]byte, error) {
	width := int(w.dataWindow.Width())

	// Build channel info.
	sortedChannels := w.channelList.SortedByName()
	pizChannels := make([]compression.PIZChannel, len(sortedChannels))
	for i, ch := range sortedChannels {
		chWidth := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		size := 1
		if ch.Type == PixelTypeFloat || ch.Type == PixelTypeUint {
			size = 2
		}
		pizChannels[i] = compression.PIZChannel{
			Size: size,
			NX:   chWidth,
			NY:   sampledRows(startY, startY+numLines-1, int(ch.YSampling)),
		}
	}

	// Rearrange from per-scanline to channel-contiguous.
	channelData, err := pizScanlineToChannelContiguous(data, sortedChannels, width, startY, numLines)
	if err != nil {
		return nil, err
	}

	// Compress with channel-aware wavelet.
	return compression.PIZCompressBytesChannels(channelData, pizChannels)
}

// pizScanlineToChannelContiguous rearranges per-scanline interleaved byte data
// to channel-contiguous format for PIZ compression. This is the inverse of
// pizChannelContiguousToScanline, and it made the same mistake in reverse:
// with a ySampling above 1 it handed the scanlines on unrearranged, and the
// file that came of it read back correctly here and wrongly everywhere else.
func pizScanlineToChannelContiguous(data []byte, channels []Channel, width, startY, numLines int) ([]byte, error) {
	rows, total := pizChunkLayout(channels, width, startY, numLines)
	if len(data) != total {
		return nil, fmt.Errorf("%w: PIZ chunk at row %d was given %d bytes and its channels hold %d",
			ErrInvalidChunkSize, startY, len(data), total)
	}

	result := make([]byte, total)
	srcPos := 0
	for y := startY; y < startY+numLines; y++ {
		for i := range rows {
			r := &rows[i]
			if !storesRow(y, r.ySampling) {
				continue
			}
			copy(result[r.offset:r.offset+r.bytesPerRow], data[srcPos:srcPos+r.bytesPerRow])
			r.offset += r.bytesPerRow
			srcPos += r.bytesPerRow
		}
	}

	return result, nil
}

// compressPXR24 compresses chunk data using PXR24.
// PXR24 converts floats to 24-bit and uses zlib compression.
func (w *ScanlineWriter) compressPXR24(data []byte, startY, numLines int) ([]byte, error) {
	width := int(w.dataWindow.Width())

	// Build channel info - channels are sorted by name in the file
	sortedChannels := w.channelList.SortedByName()

	channels := make([]compression.ChannelInfo, len(sortedChannels))
	for i, ch := range sortedChannels {
		chWidth := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		var pxrType int
		switch ch.Type {
		case PixelTypeUint:
			pxrType = 0 // pxr24PixelTypeUint
		case PixelTypeHalf:
			pxrType = 1 // pxr24PixelTypeHalf
		case PixelTypeFloat:
			pxrType = 2 // pxr24PixelTypeFloat
		}
		channels[i] = compression.ChannelInfo{
			Type:      pxrType,
			Width:     chWidth,
			Height:    sampledRows(startY, startY+numLines-1, int(ch.YSampling)),
			YSampling: int(ch.YSampling),
			FirstY:    startY,
		}
	}

	return compression.PXR24Compress(data, channels, width, numLines)
}

// decompressB44 decompresses B44/B44A-compressed chunk data.
func (r *ScanlineReader) decompressB44(data []byte, numLines int) ([]byte, error) {
	width := int(r.dataWindow.Width())
	expectedSize := r.calculateChunkSize(numLines)

	// Build channel info - channels are sorted by name in the file
	sortedChannels := r.channelList.SortedByName()
	if err := checkNoYSubsampling(sortedChannels); err != nil {
		return nil, err
	}

	channels := make([]compression.B44ChannelInfo, len(sortedChannels))
	for i, ch := range sortedChannels {
		chWidth := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		var b44Type int
		switch ch.Type {
		case PixelTypeUint:
			b44Type = 0 // b44PixelTypeUint
		case PixelTypeHalf:
			b44Type = 1 // b44PixelTypeHalf
		case PixelTypeFloat:
			b44Type = 2 // b44PixelTypeFloat
		}
		channels[i] = compression.B44ChannelInfo{
			Type:   b44Type,
			Width:  chWidth,
			Height: numLines,
		}
	}

	return compression.B44Decompress(data, channels, width, numLines, expectedSize)
}

// compressB44 compresses chunk data using B44/B44A.
func (w *ScanlineWriter) compressB44(data []byte, numLines int, flatfields bool) ([]byte, error) {
	width := int(w.dataWindow.Width())

	// Build channel info - channels are sorted by name in the file
	sortedChannels := w.channelList.SortedByName()
	if err := checkNoYSubsampling(sortedChannels); err != nil {
		return nil, err
	}

	channels := make([]compression.B44ChannelInfo, len(sortedChannels))
	for i, ch := range sortedChannels {
		chWidth := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		var b44Type int
		switch ch.Type {
		case PixelTypeUint:
			b44Type = 0 // b44PixelTypeUint
		case PixelTypeHalf:
			b44Type = 1 // b44PixelTypeHalf
		case PixelTypeFloat:
			b44Type = 2 // b44PixelTypeFloat
		}
		channels[i] = compression.B44ChannelInfo{
			Type:   b44Type,
			Width:  chWidth,
			Height: numLines,
		}
	}

	return compression.B44Compress(data, channels, width, numLines, flatfields)
}

// dwaChannels describes a file's channels for the DWA codec. DWA classifies on
// the channel name and pixel type and groups a layer's R, G and B into a
// colour-space-converted triple, so it needs the whole channel list, in the
// order the samples are interleaved: sorted by name.
func dwaChannels(cl *ChannelList) []compression.DwaChannel {
	sorted := cl.SortedByName()
	out := make([]compression.DwaChannel, len(sorted))
	for i, ch := range sorted {
		var pixelType int
		switch ch.Type {
		case PixelTypeUint:
			pixelType = compression.DwaPixelTypeUint
		case PixelTypeHalf:
			pixelType = compression.DwaPixelTypeHalf
		case PixelTypeFloat:
			pixelType = compression.DwaPixelTypeFloat
		}
		out[i] = compression.DwaChannel{
			Name:      ch.Name,
			PixelType: pixelType,
			XSampling: int(ch.XSampling),
			YSampling: int(ch.YSampling),
			PLinear:   ch.PLinear,
		}
	}
	return out
}

// decompressDWA decompresses chunk data using DWAA or DWAB. startY is the
// first scanline of the chunk in image coordinates; DWA needs it because a
// channel with YSampling n stores only the rows where y is a multiple of n.
func (r *ScanlineReader) decompressDWA(data []byte, startY, numLines int) ([]byte, error) {
	dst := make([]byte, r.calculateChunkSize(numLines))
	err := compression.DWADecompress(data, dwaChannels(r.channelList),
		int(r.dataWindow.Min.X), int(r.dataWindow.Max.X),
		startY, startY+numLines-1, dst)
	if err != nil {
		return nil, err
	}
	return dst, nil
}

// decompressHTJ2K decompresses chunk data using HTJ2K (High-Throughput JPEG 2000).
func (r *ScanlineReader) decompressHTJ2K(data []byte, numLines int) ([]byte, error) {
	width := int(r.dataWindow.Width())

	// Build channel info
	sortedChannels := r.channelList.SortedByName()

	channels := make([]compression.HTJ2KChannelInfo, len(sortedChannels))
	for i, ch := range sortedChannels {
		chWidth := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		chHeight := (numLines + int(ch.YSampling) - 1) / int(ch.YSampling)
		var htType int
		switch ch.Type {
		case PixelTypeUint:
			htType = compression.HTJ2KPixelTypeUint
		case PixelTypeHalf:
			htType = compression.HTJ2KPixelTypeHalf
		case PixelTypeFloat:
			htType = compression.HTJ2KPixelTypeFloat
		}
		channels[i] = compression.HTJ2KChannelInfo{
			Type:      htType,
			Width:     chWidth,
			Height:    chHeight,
			XSampling: int(ch.XSampling),
			YSampling: int(ch.YSampling),
			Name:      ch.Name,
		}
	}

	expectedSize := r.calculateChunkSize(numLines)
	return compression.HTJ2KDecompress(data, expectedSize, channels)
}

// compressHTJ2K compresses chunk data using HTJ2K (High-Throughput JPEG 2000).
// SetHTJ2KEncodeOptions asks for a codestream that differs from the one the
// reference implementation writes. See TiledWriter.SetHTJ2KEncodeOptions; the
// trade is the same, and the default is the reference's output.
func (w *ScanlineWriter) SetHTJ2KEncodeOptions(opts *compression.HTJ2KEncodeOptions) {
	w.htj2kEnc = opts
}

func (w *ScanlineWriter) compressHTJ2K(data []byte, numLines int, blockWidth int) ([]byte, error) {
	width := int(w.dataWindow.Width())

	// Build channel info
	sortedChannels := w.channelList.SortedByName()

	channels := make([]compression.HTJ2KChannelInfo, len(sortedChannels))
	for i, ch := range sortedChannels {
		chWidth := (width + int(ch.XSampling) - 1) / int(ch.XSampling)
		chHeight := (numLines + int(ch.YSampling) - 1) / int(ch.YSampling)
		var htType int
		switch ch.Type {
		case PixelTypeUint:
			htType = compression.HTJ2KPixelTypeUint
		case PixelTypeHalf:
			htType = compression.HTJ2KPixelTypeHalf
		case PixelTypeFloat:
			htType = compression.HTJ2KPixelTypeFloat
		}
		channels[i] = compression.HTJ2KChannelInfo{
			Type:      htType,
			Width:     chWidth,
			Height:    chHeight,
			XSampling: int(ch.XSampling),
			YSampling: int(ch.YSampling),
			Name:      ch.Name,
		}
	}

	return compression.HTJ2KCompressOptions(data, numLines, channels, blockWidth, w.htj2kEnc)
}

// compressDWA compresses chunk data using DWAA or DWAB. DWAA and DWAB differ
// only in how many scanlines a chunk holds, which the caller has already
// decided, so the chunk format itself is the same.
func (w *ScanlineWriter) compressDWA(data []byte, startY, numLines int) ([]byte, error) {
	// Get compression level from header (defaults to 45.0 if not set)
	level := w.header.DWACompressionLevel()

	return compression.DWACompress(data, dwaChannels(w.channelList),
		int(w.dataWindow.Min.X), int(w.dataWindow.Max.X),
		startY, startY+numLines-1, level)
}

// Close finalizes the file.
// After Close is called, the ScanlineWriter should not be used.
func (w *ScanlineWriter) Close() error {
	err := w.writer.Close()
	// Clear references to help Windows release file handles
	w.writer = nil
	w.header = nil
	w.frameBuffer = nil
	w.channelList = nil

	// Force garbage collection to ensure immediate release of file handles on Windows
	// This is a workaround for Windows file handle behavior where file handles
	// may not be released immediately after Close() even with cleared references
	runtime.GC()

	return err
}
