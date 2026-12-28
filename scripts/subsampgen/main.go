// Command subsampgen writes a subsampled scanline EXR in one compression and
// reads it back, printing each channel's samples in the form
// scripts/exrpartdump prints so the two readings can be compared by key.
//
// Subsampling is the format's luminance/chroma mechanism and it was broken in
// both axes. Horizontally, the row functions are indexed by stored column while
// their per-pixel fallbacks passed that index to an accessor that divides by
// XSampling again — and since the fast paths require XSampling of 1, the
// fallback is the only path a subsampled channel ever takes, in both
// directions. A round trip through this library agreed with itself perfectly
// while libOpenEXR read 316 of 512 samples differently, on ten of twelve
// codecs. Vertically, every channel contributed a row to every scanline, so the
// chunks were the wrong size: five codecs produced files the reference could
// not decompress and pxr24 produced one it read with 359 of 384 samples wrong.
//
//	subsampgen [-size WxH] [-origin X,Y] [-mixed] <outdir> <codec> <xSampling> <ySampling>
//
// The image used to be 16x16 at the origin. At that size no PIZ chunk is
// smaller than its samples, so every one was stored raw and the PIZ codec never
// ran: PIZ put each channel's rows in the wrong order whenever ySampling was
// above 1, in both directions, and the gate's check of exactly that case
// passed. The default is now 60x42 with its corner at (6, -12): two PIZ chunks
// and three ZIP ones, the last of each a partial one. Whether each chunk did
// compress is for the caller to check (scripts/chunkpacked.py); this program
// cannot know what the caller expects of a codec.
//
// The format wants the data window's corner and its size to be multiples of
// every channel's sampling, and the reference will not open a file where they
// are not ("minimum y coordinate (7) of the data window is not a multiple of
// the y subsampling factor (2)"). This library writes such a header without
// complaint, so the check is made here. One consequence: with ySampling 2
// every chunk starts on a row the channel holds, since chunks are 16 or 32
// rows. A chunk that starts between a channel's rows takes a ySampling that
// does not divide the chunk height, and 3 is the smallest. The default window
// suits a sampling of 1, 2 or 3 in either direction.
//
// Every sample is defined by where it is: the channel sorted i-th holds
//
//	code = 150*i + 5*(x - minX) + (y - minY)
//
// at image pixel (x, y), stored as 1024 + code in a HALF channel and as
// 25600 + code in a UINT one. Both are integers the type holds exactly, and
// both put the bit pattern 0x6400 + code in the file. Consecutive codes being
// consecutive bit patterns is what keeps PIZ's table of used values short
// enough that a 10-row chunk still compresses.
//
// The program fails if what it reads back is not what it wrote, so a caller
// that gets output has the pattern. Output on stdout is "<channel> <x> <y>
// <value>" in each channel's own coordinates, as exrpartdump prints them:
// column x of a channel with xSampling 2 is the window's column 2x.
//
// -mixed replaces the three HALF channels with five: BY, RY and Y as before,
// a full-resolution UINT channel ID that sorts between them, and a subsampled
// UINT channel ZS after them.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"

	"github.com/mrjoshuak/go-openexr/exr"
)

var codecs = map[string]exr.Compression{
	"b44":   exr.CompressionB44,
	"dwaa":  exr.CompressionDWAA,
	"none":  exr.CompressionNone,
	"rle":   exr.CompressionRLE,
	"zips":  exr.CompressionZIPS,
	"zip":   exr.CompressionZIP,
	"piz":   exr.CompressionPIZ,
	"pxr24": exr.CompressionPXR24,
}

// code is the pattern: an integer that says which channel, column and row a
// sample belongs to. col and row are counted from the data window's corner.
func code(ci, col, row int) int {
	return 150*ci + 5*col + row
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

func main() {
	size := flag.String("size", "60x42", "image size as WxH")
	origin := flag.String("origin", "6,-12", "data window corner as X,Y")
	mixed := flag.Bool("mixed", false, "add a full-resolution and a subsampled UINT channel")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: subsampgen [-size WxH] [-origin X,Y] [-mixed] <outdir> <codec> <xSampling> <ySampling>")
	}
	flag.Parse()
	if flag.NArg() != 4 {
		flag.Usage()
		os.Exit(1)
	}
	var w, h, minX, minY int
	if _, err := fmt.Sscanf(*size, "%dx%d", &w, &h); err != nil || w < 1 || h < 1 {
		fail("-size %q: want WxH", *size)
	}
	if _, err := fmt.Sscanf(*origin, "%d,%d", &minX, &minY); err != nil {
		fail("-origin %q: want X,Y", *origin)
	}
	dir, name := flag.Arg(0), flag.Arg(1)
	xs, err := strconv.Atoi(flag.Arg(2))
	if err != nil || xs < 1 {
		fail("xSampling %q: want a positive integer", flag.Arg(2))
	}
	ys, err := strconv.Atoi(flag.Arg(3))
	if err != nil || ys < 1 {
		fail("ySampling %q: want a positive integer", flag.Arg(3))
	}
	comp, ok := codecs[name]
	if !ok {
		fail("unknown codec %q", name)
	}
	if minX%xs != 0 || w%xs != 0 || minY%ys != 0 || h%ys != 0 {
		fail("a %dx%d window at (%d,%d) is not a whole number of %dx%d samples; the reference refuses such a file",
			w, h, minX, minY, xs, ys)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		fail("%v", err)
	}

	hdr := exr.NewScanlineHeader(w, h)
	dw := exr.Box2i{
		Min: exr.V2i{X: int32(minX), Y: int32(minY)},
		Max: exr.V2i{X: int32(minX + w - 1), Y: int32(minY + h - 1)},
	}
	hdr.SetDataWindow(dw)
	hdr.SetCompression(comp)
	cl := exr.NewChannelList()
	cl.Add(exr.Channel{Name: "Y", Type: exr.PixelTypeHalf, XSampling: 1, YSampling: 1})
	cl.Add(exr.Channel{Name: "BY", Type: exr.PixelTypeHalf, XSampling: int32(xs), YSampling: int32(ys)})
	cl.Add(exr.Channel{Name: "RY", Type: exr.PixelTypeHalf, XSampling: int32(xs), YSampling: int32(ys)})
	if *mixed {
		cl.Add(exr.Channel{Name: "ID", Type: exr.PixelTypeUint, XSampling: 1, YSampling: 1})
		cl.Add(exr.Channel{Name: "ZS", Type: exr.PixelTypeUint, XSampling: int32(xs), YSampling: int32(ys)})
	}
	hdr.SetChannels(cl)
	channels := hdr.Channels().SortedByName()

	// each calls fn for every sample the window holds of every channel.
	each := func(fn func(ci int, ch exr.Channel, x, y int)) {
		for ci, ch := range channels {
			cxs, cys := int(ch.XSampling), int(ch.YSampling)
			for y := minY; y <= minY+h-1; y += cys {
				for x := minX; x <= minX+w-1; x += cxs {
					fn(ci, ch, x, y)
				}
			}
		}
	}
	// A HALF holds every integer below 2048 exactly and no more than that.
	each(func(ci int, ch exr.Channel, x, y int) {
		if c := code(ci, x-minX, y-minY); ch.Type == exr.PixelTypeHalf && c > 1023 {
			fail("the pattern does not fit a HALF at this size: %s(%d,%d) would be %d", ch.Name, x, y, 1024+c)
		}
	})

	suffix := ""
	if *mixed {
		suffix = "_mixed"
	}
	path := filepath.Join(dir, fmt.Sprintf("sub_%s_%dx%d%s.exr", name, xs, ys, suffix))
	f, err := os.Create(path)
	if err != nil {
		fail("%v", err)
	}
	wr, err := exr.NewScanlineWriter(f, hdr)
	if err != nil {
		fail("NewScanlineWriter: %v", err)
	}
	fb, _ := exr.AllocateChannels(hdr.Channels(), dw)
	each(func(ci int, ch exr.Channel, x, y int) {
		c := code(ci, x-minX, y-minY)
		if ch.Type == exr.PixelTypeUint {
			fb.Get(ch.Name).SetUint32(x, y, uint32(25600+c))
			return
		}
		fb.Get(ch.Name).SetFloat32(x, y, float32(1024+c))
	})
	wr.SetFrameBuffer(fb)
	if err := wr.WritePixels(minY, minY+h-1); err != nil {
		fail("WritePixels: %v", err)
	}
	if err := wr.Close(); err != nil {
		fail("Close: %v", err)
	}
	if err := f.Close(); err != nil {
		fail("%v", err)
	}

	// Read it back with this library and print in exrpartdump's coordinates.
	in, err := exr.OpenFile(path)
	if err != nil {
		fail("open: %v", err)
	}
	defer in.Close()
	r, err := exr.NewScanlineReader(in)
	if err != nil {
		fail("NewScanlineReader: %v", err)
	}
	rfb, _ := exr.AllocateChannels(in.Header(0).Channels(), in.Header(0).DataWindow())
	r.SetFrameBuffer(rfb)
	if err := r.ReadPixels(minY, minY+h-1); err != nil {
		fail("ReadPixels: %v", err)
	}

	out := bufio.NewWriter(os.Stdout)
	fmt.Fprintf(out, "# file %s\n", path)
	total, wrong, first := 0, 0, ""
	each(func(ci int, ch exr.Channel, x, y int) {
		c := code(ci, x-minX, y-minY)
		var got, want float64
		if ch.Type == exr.PixelTypeUint {
			got, want = float64(rfb.Get(ch.Name).GetUint32(x, y)), float64(25600+c)
		} else {
			got, want = float64(rfb.Get(ch.Name).GetFloat32(x, y)), float64(1024+c)
		}
		total++
		if got != want {
			wrong++
			if first == "" {
				first = fmt.Sprintf("%s(%d,%d) is %v, wrote %v", ch.Name, x, y, got, want)
			}
		}
		cxs, cys := int(ch.XSampling), int(ch.YSampling)
		fmt.Fprintf(out, "%s %d %d %.9g\n", ch.Name, (x-minX)/cxs, (y-minY)/cys, got)
	})
	if err := out.Flush(); err != nil {
		fail("%v", err)
	}
	if wrong > 0 {
		fail("read back %d of %d samples wrong (first: %s)", wrong, total, first)
	}
}
