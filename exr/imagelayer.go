package exr

import (
	"fmt"
	"io"
)

// Image is a whole EXR part read into memory, one plane per channel.
//
// This is OpenEXRUtil's Image in Go terms: the answer to "read this file, I do
// not want to think about frame buffers, slices, sampling or chunk order".
// Everything in this package below it stays available and is what a pipeline
// that cares about memory should use — ReadRegion for a viewport,
// ReadRegionLevel for a mipmap level, the scanline and tiled readers for
// streaming. This is for the many cases that are not those: read a 2K frame,
// look at the pixels, write something out.
//
// Samples are float32 whatever the channel's stored type, for the same reason
// RegionSamples uses float32 — code that wants to look at pixels wants numbers,
// not three storage cases. A UINT channel's values are converted, so a channel
// carrying object IDs above 2^24 loses exactness; ReadImage says so by
// returning ErrUintChannelNotExact rather than quietly rounding.
type Image struct {
	// DataWindow is the rectangle the planes cover. A plane has
	// DataWindow.Width()*DataWindow.Height() samples in row order, and sample
	// (x, y) lives at index (y-DataWindow.Min.Y)*width + (x-DataWindow.Min.X).
	DataWindow Box2i
	// Channels is the channel names in the file's own sorted order.
	Channels []string
	// Planes maps a channel name to its samples.
	Planes map[string][]float32
	// Header is the part's header, for attributes the caller cares about.
	Header *Header
}

// ErrUintChannelNotExact reports that a UINT channel held a value that float32
// cannot represent exactly.
var ErrUintChannelNotExact = fmt.Errorf("exr: a UINT channel holds values above 2^24, " +
	"which float32 cannot represent exactly; read it through a frame buffer instead")

// Width and Height are the data window's dimensions.
func (im *Image) Width() int  { return int(im.DataWindow.Width()) }
func (im *Image) Height() int { return int(im.DataWindow.Height()) }

// At returns one sample in window-absolute coordinates, as every accessor in
// this package does. Coordinates outside the data window, or an unknown
// channel, return 0.
func (im *Image) At(channel string, x, y int) float32 {
	p, ok := im.Planes[channel]
	if !ok {
		return 0
	}
	if x < int(im.DataWindow.Min.X) || x > int(im.DataWindow.Max.X) ||
		y < int(im.DataWindow.Min.Y) || y > int(im.DataWindow.Max.Y) {
		return 0
	}
	w := im.Width()
	return p[(y-int(im.DataWindow.Min.Y))*w+(x-int(im.DataWindow.Min.X))]
}

// ReadImage reads a whole part into memory.
//
// It handles scanline and tiled parts, at level (0, 0) for a tiled one; a
// caller wanting another level has asked a question specific enough that
// ReadRegionLevel is the better call, and this one would only guess at which
// level was meant.
//
// Subsampled channels are refused by name rather than silently resampled. A
// plane per channel with one shared window has nowhere to put a channel that
// stores fewer samples than the window has pixels, and inventing the missing
// ones would make this convenience layer quietly lossy in a way the layer below
// it is not. Read those through a frame buffer, where the sampling is explicit.
//
// A deep part is refused for the same reason ReadRegion refuses one: its chunks
// hold a variable number of samples per pixel, which is not a plane.
func ReadImage(f *File, part int) (*Image, error) {
	h := f.Header(part)
	if h == nil {
		return nil, fmt.Errorf("exr: invalid part index %d", part)
	}
	if headerIsDeep(h) {
		return nil, fmt.Errorf("exr: part %d is deep; an Image is one plane per "+
			"channel and a deep part stores a variable number of samples per pixel — "+
			"use the deep readers", part)
	}

	dw := h.DataWindow()
	sorted := h.Channels().SortedByName()
	for _, ch := range sorted {
		if ch.XSampling != 1 || ch.YSampling != 1 {
			return nil, fmt.Errorf("exr: ReadImage does not resample: channel %s has "+
				"sampling %d,%d and stores fewer samples than the data window has "+
				"pixels — read it through a frame buffer", ch.Name, ch.XSampling, ch.YSampling)
		}
	}

	im := &Image{
		DataWindow: dw,
		Channels:   make([]string, len(sorted)),
		Planes:     make(map[string][]float32, len(sorted)),
		Header:     h,
	}
	w, hgt := int(dw.Width()), int(dw.Height())
	for i, ch := range sorted {
		im.Channels[i] = ch.Name
		im.Planes[ch.Name] = make([]float32, w*hgt)
	}

	// AllocateChannelsLimit rather than AllocateChannels: the latter returns an
	// empty frame buffer when the allocation exceeds the limit, and reading
	// into an empty frame buffer produces an image of zeros with no error. A
	// convenience layer that silently returns a black frame for a large file is
	// worse than one that refuses.
	fb, _, err := AllocateChannelsLimit(h.Channels(), dw, DefaultAllocationLimit)
	if err != nil {
		return nil, fmt.Errorf("exr: allocating planes for part %d: %w", part, err)
	}
	if h.IsTiled() {
		tr, err := NewTiledReaderPart(f, part)
		if err != nil {
			return nil, err
		}
		tr.SetFrameBuffer(fb)
		td := h.TileDescription()
		nx := (w + int(td.XSize) - 1) / int(td.XSize)
		ny := (hgt + int(td.YSize) - 1) / int(td.YSize)
		if err := tr.ReadTiles(0, 0, nx-1, ny-1); err != nil {
			return nil, err
		}
	} else {
		sr, err := NewScanlineReaderPart(f, part)
		if err != nil {
			return nil, err
		}
		sr.SetFrameBuffer(fb)
		if err := sr.ReadPixels(int(dw.Min.Y), int(dw.Max.Y)); err != nil {
			return nil, err
		}
	}

	// A UINT channel above 2^24 cannot survive float32 exactly. Say so rather
	// than round: an object-ID channel that silently loses its high bits is
	// the sort of thing that is noticed three departments downstream.
	uintChannels := map[string]bool{}
	for _, ch := range sorted {
		if ch.Type == PixelTypeUint {
			uintChannels[ch.Name] = true
		}
	}

	for _, name := range im.Channels {
		s := fb.Get(name)
		if s == nil {
			continue
		}
		plane := im.Planes[name]
		checked := uintChannels[name]
		for y := int(dw.Min.Y); y <= int(dw.Max.Y); y++ {
			row := (y - int(dw.Min.Y)) * w
			for x := int(dw.Min.X); x <= int(dw.Max.X); x++ {
				v := s.GetFloat32(x, y)
				if checked && (v >= 16777216 || v <= -16777216) {
					return nil, fmt.Errorf("%w: channel %s at (%d,%d) holds %v",
						ErrUintChannelNotExact, name, x, y, v)
				}
				plane[row+(x-int(dw.Min.X))] = v
			}
		}
	}
	return im, nil
}

// ReadImageFrom opens a reader and reads part 0 into memory, which is the whole
// of what most callers of this layer want.
func ReadImageFrom(r io.ReaderAt, size int64) (*Image, error) {
	f, err := Open(r, size)
	if err != nil {
		return nil, err
	}
	return ReadImage(f, 0)
}
