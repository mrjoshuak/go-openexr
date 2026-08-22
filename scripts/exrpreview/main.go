// Command exrpreview writes a file carrying a preview and then replaces that
// preview in place, so the gate can hand the result to libOpenEXR and confirm
// the file still opens.
//
//	exrpreview <out.exr>
//
// The check it feeds is the one that matters for UpdatePreviewImage: writing
// into the middle of an already-written header corrupts the file silently if
// the offset is wrong by one attribute, and only a reader that is not this
// library can say so.
package main

import (
	"fmt"
	"os"

	"github.com/mrjoshuak/go-openexr/exr"
)

func main() {
	const w, h, pw, ph = 32, 16, 8, 4
	hdr := exr.NewScanlineHeader(w, h)
	hdr.SetCompression(exr.CompressionZIP)
	cl := exr.NewChannelList()
	for _, n := range []string{"B", "G", "R"} {
		cl.Add(exr.Channel{Name: n, Type: exr.PixelTypeHalf, XSampling: 1, YSampling: 1})
	}
	hdr.SetChannels(cl)
	px := make([]byte, pw*ph*4)
	for i := range px {
		px[i] = byte(i * 3)
	}
	hdr.SetPreview(exr.Preview{Width: pw, Height: ph, Pixels: px})

	f, _ := os.Create(os.Args[1])
	wr, err := exr.NewScanlineWriter(f, hdr)
	if err != nil {
		panic(err)
	}
	fb, _ := exr.AllocateChannels(hdr.Channels(), hdr.DataWindow())
	for ci, n := range []string{"B", "G", "R"} {
		s := fb.Get(n)
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				s.SetFloat32(x, y, float32(ci)*0.25+float32(x)/64)
			}
		}
	}
	wr.SetFrameBuffer(fb)
	if err := wr.WritePixels(0, h-1); err != nil {
		panic(err)
	}
	wr.Close()
	f.Close()

	repl := make([]byte, pw*ph*4)
	for i := range repl {
		repl[i] = byte(255 - i)
	}
	uf, _ := os.OpenFile(os.Args[1], os.O_RDWR, 0o644)
	st, _ := uf.Stat()
	if err := exr.UpdatePreviewImage(uf, st.Size(), uf, exr.Preview{Width: pw, Height: ph, Pixels: repl}); err != nil {
		panic(err)
	}
	uf.Close()
	fmt.Println("updated", os.Args[1])
}
