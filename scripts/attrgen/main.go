// Command attrgen writes an EXR carrying every attribute type this library
// models, with distinctive values, so the reference can be asked what it reads
// back — and reads such attributes from a file, printing them in a fixed form,
// so a reference-written file can be checked in the other direction.
//
//	attrgen write <out.exr>
//	attrgen read <in.exr>
//
// It exists because header attributes round-tripped for years without the
// reference ever being asked whether it agreed with the serialisation, and the
// one time it was asked — floatvector, v1.4.15 — the answer was no, in both
// directions at once, with the tests asserting the wrong format as the
// expectation. The values here are distinctive so that a field written in the
// wrong order, at the wrong width or with a swapped pair cannot read back as
// itself.
//
// The read mode prints one line per attribute in the form "name=value" with
// values rendered the way this library parsed them, so the gate can compare
// against what it told exrstdattr to write.
package main

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/mrjoshuak/go-openexr/exr"
)

const w, h = 8, 8

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

func writeFile(path string) {
	hdr := exr.NewScanlineHeader(w, h)
	hdr.SetCompression(exr.CompressionNone)
	cl := exr.NewChannelList()
	cl.Add(exr.Channel{Name: "Y", Type: exr.PixelTypeHalf, XSampling: 1, YSampling: 1})
	hdr.SetChannels(cl)

	set := func(name string, typ exr.AttributeType, v any) {
		hdr.Set(&exr.Attribute{Name: name, Type: typ, Value: v})
	}

	// Every value is asymmetric on purpose: no two components equal, so a
	// swapped pair or a transposed matrix cannot compare clean.
	set("chromaticities", exr.AttrTypeChromaticities, exr.Chromaticities{
		RedX: 0.64, RedY: 0.33, GreenX: 0.3, GreenY: 0.6,
		BlueX: 0.15, BlueY: 0.06, WhiteX: 0.3127, WhiteY: 0.329,
	})
	set("envmap", exr.AttrTypeEnvmap, exr.EnvMap(1)) // cube map
	set("keyCode", exr.AttrTypeKeycode, exr.KeyCode{
		FilmMfcCode: 1, FilmType: 2, Prefix: 345678, Count: 1234,
		PerfOffset: 3, PerfsPerFrame: 4, PerfsPerCount: 64,
	})
	tc, err := exr.NewTimeCode(13, 57, 41, 23, false)
	if err != nil {
		fail("NewTimeCode: %v", err)
	}
	set("timeCode", exr.AttrTypeTimecode, tc)
	set("framesPerSecond", exr.AttrTypeRational, exr.Rational{Num: 24000, Denom: 1001})
	set("owner", exr.AttrTypeString, "attrgen")
	set("multiView", exr.AttrTypeStringVector, []string{"left", "right"})
	set("myDouble", exr.AttrTypeDouble, float64(2.5000000000000004))
	set("myM33f", exr.AttrTypeM33f, exr.M33f{1, 2, 3, 4, 5, 6, 7, 8, 9})
	set("myM44f", exr.AttrTypeM44f, exr.M44f{
		1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16,
	})
	set("myV2f", exr.AttrTypeV2f, exr.V2f{X: 1.5, Y: -2.5})
	set("myV2i", exr.AttrTypeV2i, exr.V2i{X: 11, Y: -7})
	set("myV3f", exr.AttrTypeV3f, exr.V3f{X: 1.5, Y: -2.5, Z: 3.25})
	set("myV3i", exr.AttrTypeV3i, exr.V3i{X: 4, Y: -5, Z: 6})

	f, err := os.Create(path)
	if err != nil {
		fail("%v", err)
	}
	defer f.Close()
	wr, err := exr.NewScanlineWriter(f, hdr)
	if err != nil {
		fail("NewScanlineWriter: %v", err)
	}
	fb, _ := exr.AllocateChannels(hdr.Channels(), hdr.DataWindow())
	s := fb.Get("Y")
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			s.SetFloat32(x, y, 0.5)
		}
	}
	wr.SetFrameBuffer(fb)
	if err := wr.WritePixels(0, h-1); err != nil {
		fail("WritePixels: %v", err)
	}
	if err := wr.Close(); err != nil {
		fail("Close: %v", err)
	}
	fmt.Println("wrote", path)
}

func readFile(path string) {
	f, err := exr.OpenFile(path)
	if err != nil {
		fail("open: %v", err)
	}
	defer f.Close()
	hdr := f.Header(0)

	var lines []string
	for _, attr := range hdr.Attributes() {
		name := attr.Name
		var v string
		switch val := attr.Value.(type) {
		case exr.Chromaticities:
			v = fmt.Sprintf("%g %g %g %g %g %g %g %g",
				val.RedX, val.RedY, val.GreenX, val.GreenY,
				val.BlueX, val.BlueY, val.WhiteX, val.WhiteY)
		case exr.KeyCode:
			v = fmt.Sprintf("%d %d %d %d %d %d %d",
				val.FilmMfcCode, val.FilmType, val.Prefix, val.Count,
				val.PerfOffset, val.PerfsPerFrame, val.PerfsPerCount)
		case exr.TimeCode:
			v = fmt.Sprintf("%02d:%02d:%02d:%02d", val.Hours(), val.Minutes(),
				val.Seconds(), val.Frame())
		case exr.Rational:
			v = fmt.Sprintf("%d/%d", val.Num, val.Denom)
		case []string:
			v = strings.Join(val, ",")
		case string:
			v = val
		case float64:
			v = fmt.Sprintf("%.17g", val)
		case exr.EnvMap:
			v = fmt.Sprintf("%d", int(val))
		default:
			continue // structural attributes are covered elsewhere
		}
		lines = append(lines, fmt.Sprintf("%s=%s", name, v))
	}
	sort.Strings(lines)
	for _, l := range lines {
		fmt.Println(l)
	}
}

func main() {
	if len(os.Args) != 3 {
		fail("usage: attrgen write <out.exr> | attrgen read <in.exr>")
	}
	switch os.Args[1] {
	case "write":
		writeFile(os.Args[2])
	case "read":
		readFile(os.Args[2])
	default:
		fail("unknown mode %q", os.Args[1])
	}
}
