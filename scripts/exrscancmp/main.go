// Command exrscancmp reads two single-part scanline EXRs with this library and
// says whether the second holds the first's samples, bit for bit.
//
// scripts/validate.sh uses it for HTJ2K, where the reference writes the file
// and also rewrites it uncompressed. The uncompressed file is the reference's
// own reading of the HTJ2K one, and this library's reading of uncompressed
// files is held to the reference elsewhere in the gate, so the comparison
// anchors to the reference and not to this library's HTJ2K codec. It needs no
// tolerance and carries all 32 bits of a uint, which a PFM or a %.9g dump of a
// float does not.
//
//	exrscancmp <want.exr> <got.exr>
//
// It prints one line and exits zero whenever it reached a verdict:
//
//	exact <samples>
//	differ <differing> of <samples>, first <channel> (<x>,<y>): got <bits>, want <bits>
//	unsupported <message>    reading got.exr returned ErrHTJ2KUnsupported
//	error <message>          reading got.exr returned any other error
//
// It exits one if want.exr cannot be read or the two files are not comparable.
package main

import (
	"errors"
	"fmt"
	"math"
	"os"

	"github.com/mrjoshuak/go-openexr/compression"
	"github.com/mrjoshuak/go-openexr/exr"
)

type image struct {
	window   exr.Box2i
	channels []exr.Channel
	samples  *exr.FrameBuffer
}

func read(path string) (*image, error) {
	f, err := exr.OpenFile(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r, err := exr.NewScanlineReader(f)
	if err != nil {
		return nil, err
	}
	img := &image{window: r.DataWindow(), channels: r.Header().Channels().SortedByName()}
	img.samples, _ = exr.AllocateChannels(r.Header().Channels(), img.window)
	r.SetFrameBuffer(img.samples)
	if err := r.ReadPixels(int(img.window.Min.Y), int(img.window.Max.Y)); err != nil {
		return nil, err
	}
	return img, nil
}

// bits returns one sample's stored bit pattern.
func (m *image) bits(c exr.Channel, x, y int) uint32 {
	s := m.samples.Get(c.Name)
	switch c.Type {
	case exr.PixelTypeUint:
		return s.GetUint32(x, y)
	case exr.PixelTypeHalf:
		return uint32(s.GetHalf(x, y).Bits())
	default:
		return math.Float32bits(s.GetFloat32(x, y))
	}
}

func compare(want, got *image) (string, error) {
	if want.window != got.window || len(want.channels) != len(got.channels) {
		return "", fmt.Errorf("the files differ in data window or channel count")
	}
	total, differing, first := 0, 0, ""
	for i, c := range want.channels {
		if g := got.channels[i]; g.Name != c.Name || g.Type != c.Type {
			return "", fmt.Errorf("channel %d is %s %v in one file and %s %v in the other", i, c.Name, c.Type, g.Name, g.Type)
		}
		for y := int(want.window.Min.Y); y <= int(want.window.Max.Y); y++ {
			for x := int(want.window.Min.X); x <= int(want.window.Max.X); x++ {
				total++
				w, g := want.bits(c, x, y), got.bits(c, x, y)
				if w == g {
					continue
				}
				if differing == 0 {
					first = fmt.Sprintf("%s (%d,%d): got %#x, want %#x", c.Name, x, y, g, w)
				}
				differing++
			}
		}
	}
	if total == 0 {
		return "", errors.New("no samples to compare")
	}
	if differing > 0 {
		return fmt.Sprintf("differ %d of %d, first %s", differing, total, first), nil
	}
	return fmt.Sprintf("exact %d", total), nil
}

func run(wantPath, gotPath string) (string, error) {
	want, err := read(wantPath)
	if err != nil {
		return "", fmt.Errorf("%s: %w", wantPath, err)
	}
	got, err := read(gotPath)
	if errors.Is(err, compression.ErrHTJ2KUnsupported) {
		return "unsupported " + err.Error(), nil
	}
	if err != nil {
		return "error " + err.Error(), nil
	}
	return compare(want, got)
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: exrscancmp <want.exr> <got.exr>")
		os.Exit(2)
	}
	verdict, err := run(os.Args[1], os.Args[2])
	if err != nil {
		fmt.Fprintf(os.Stderr, "ERROR %v\n", err)
		os.Exit(1)
	}
	fmt.Println(verdict)
}
