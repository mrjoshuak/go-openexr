package exr

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// ErrNoPreviewAttribute is returned when a file has no preview to update.
var ErrNoPreviewAttribute = errors.New("exr: file has no preview attribute to update")

// ErrPreviewSizeMismatch is returned when the replacement preview is not the
// same size as the one already in the file.
var ErrPreviewSizeMismatch = errors.New("exr: replacement preview has different dimensions")

// UpdatePreviewImage replaces a file's preview image in place, without
// rewriting the pixels.
//
// This is libOpenEXR's updatePreviewImage, and it exists because a preview is
// usually made by something that reads the finished file — a thumbnailer, or
// exrmakepreview — long after the renderer has moved on. Rewriting a 200 MB
// frame to change a 128x128 thumbnail is the alternative, and for a sequence
// on shared storage that is the difference between a background job and an
// outage.
//
// The replacement must have the same dimensions as the preview already in the
// file, which is the same restriction the reference imposes and for the same
// reason: the new bytes go exactly where the old ones were, so the attribute's
// declared size — and every chunk offset after it — must not move. A file
// written without a preview has nowhere to put one and is refused by name;
// reserve the space at write time with Header.SetPreview.
//
// The io.WriterAt is written only inside the preview's pixel bytes. If it
// refers to the same file the reader is reading, the caller is responsible for
// there being no concurrent read of that range.
func UpdatePreviewImage(r io.ReaderAt, size int64, w io.WriterAt, p Preview) error {
	if uint64(p.Width)*uint64(p.Height)*4 != uint64(len(p.Pixels)) {
		return fmt.Errorf("exr: preview is %dx%d, which needs %d pixel bytes, but has %d",
			p.Width, p.Height, uint64(p.Width)*uint64(p.Height)*4, len(p.Pixels))
	}

	f, err := Open(r, size)
	if err != nil {
		return err
	}
	existing := f.Header(0).Get(attrNamePreview)
	if existing == nil {
		return ErrNoPreviewAttribute
	}
	cur, ok := existing.Value.(Preview)
	if !ok {
		return ErrNoPreviewAttribute
	}
	if cur.Width != p.Width || cur.Height != p.Height {
		return fmt.Errorf("%w: file holds %dx%d, replacement is %dx%d; the new bytes "+
			"must occupy exactly the old ones so that no chunk offset moves",
			ErrPreviewSizeMismatch, cur.Width, cur.Height, p.Width, p.Height)
	}

	off, err := previewPixelOffset(r, size)
	if err != nil {
		return err
	}
	if _, err := w.WriteAt(p.Pixels, off); err != nil {
		return fmt.Errorf("exr: writing preview pixels: %w", err)
	}
	return nil
}

// previewPixelOffset returns the absolute byte offset of the preview
// attribute's pixel data in part 0's header.
//
// It walks the header rather than searching for a byte pattern: a preview's
// pixels are arbitrary bytes and can contain anything a search would look for,
// including the attribute's own name.
func previewPixelOffset(r io.ReaderAt, size int64) (int64, error) {
	// The header follows the 4-byte magic and the 4-byte version.
	const headerStart = 8
	buf := make([]byte, size-headerStart)
	if _, err := r.ReadAt(buf, headerStart); err != nil && err != io.EOF {
		return 0, err
	}

	pos := 0
	readString := func() (string, bool) {
		start := pos
		for pos < len(buf) && buf[pos] != 0 {
			pos++
		}
		if pos >= len(buf) {
			return "", false
		}
		s := string(buf[start:pos])
		pos++ // the terminator
		return s, true
	}

	for {
		name, ok := readString()
		if !ok {
			return 0, errors.New("exr: header ended before the preview attribute")
		}
		if name == "" {
			return 0, ErrNoPreviewAttribute // end of header
		}
		typ, ok := readString()
		if !ok {
			return 0, errors.New("exr: header ended inside an attribute type")
		}
		if pos+4 > len(buf) {
			return 0, errors.New("exr: header ended inside an attribute size")
		}
		attrSize := int(int32(binary.LittleEndian.Uint32(buf[pos:])))
		pos += 4
		if attrSize < 0 || pos+attrSize > len(buf) {
			return 0, fmt.Errorf("exr: attribute %q declares %d bytes, which does not fit",
				name, attrSize)
		}
		if name == attrNamePreview && typ == string(AttrTypePreview) {
			// The value is width, height, then the pixels.
			if attrSize < 8 {
				return 0, fmt.Errorf("exr: preview attribute holds only %d bytes", attrSize)
			}
			return int64(headerStart + pos + 8), nil
		}
		pos += attrSize
	}
}

// attrNamePreview is the attribute the format reserves for a thumbnail.
const attrNamePreview = "preview"
