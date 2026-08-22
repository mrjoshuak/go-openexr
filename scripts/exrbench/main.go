// Command exrbench times this library writing and reading one scanline image,
// in the same shape as scripts/exrbench/exrbench.cpp times libOpenEXR, so the
// two can be quoted against each other.
//
//	exrbench <codec> <width> <height> <reps>
//
// It prints the same two lines the C++ tool prints, best-of-reps in
// milliseconds. The sample function is written out identically in both
// languages: content matters for a lossy codec — B44's cost depends on how
// many shifts its search needs, DWA's on the quantised coefficients — so a
// comparison on different pixels would measure the fixtures rather than the
// implementations.
package main

import (
	"fmt"
	"os"
	"time"

	"github.com/mrjoshuak/go-openexr/exr"
)

func codecFor(name string) exr.Compression {
	switch name {
	case "zip":
		return exr.CompressionZIP
	case "b44":
		return exr.CompressionB44
	case "dwab":
		return exr.CompressionDWAB
	case "piz":
		return exr.CompressionPIZ
	case "none":
		return exr.CompressionNone
	}
	fmt.Fprintf(os.Stderr, "unknown codec %s\n", name)
	os.Exit(2)
	return exr.CompressionNone
}

func main() {
	if len(os.Args) != 5 {
		fmt.Fprintln(os.Stderr, "usage: exrbench <codec> <width> <height> <reps>")
		os.Exit(2)
	}
	codec := os.Args[1]
	var w, h, reps int
	fmt.Sscan(os.Args[2], &w)
	fmt.Sscan(os.Args[3], &h)
	fmt.Sscan(os.Args[4], &reps)
	path := "/tmp/exrbench_go.exr"

	bestWrite, bestRead := 1e30, 1e30
	for r := 0; r < reps; r++ {
		hdr := exr.NewScanlineHeader(w, h)
		hdr.SetCompression(codecFor(codec))
		cl := exr.NewChannelList()
		for _, n := range []string{"B", "G", "R"} {
			cl.Add(exr.Channel{Name: n, Type: exr.PixelTypeHalf, XSampling: 1, YSampling: 1})
		}
		hdr.SetChannels(cl)

		fb, _ := exr.AllocateChannels(hdr.Channels(), hdr.DataWindow())
		sr, sg, sb := fb.Get("R"), fb.Get("G"), fb.Get("B")
		for y := 0; y < h; y++ {
			for x := 0; x < w; x++ {
				sr.SetFloat32(x, y, 0.5+0.4*float32((x*7+y*3)%251)/251.0)
				sg.SetFloat32(x, y, 0.25+0.5*float32((x*13+y*11)%241)/241.0)
				sb.SetFloat32(x, y, 0.125+0.75*float32((x*5+y*17)%233)/233.0)
			}
		}

		t0 := time.Now()
		f, err := os.Create(path)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		wr, err := exr.NewScanlineWriter(f, hdr)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		wr.SetFrameBuffer(fb)
		if err := wr.WritePixels(0, h-1); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := wr.Close(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		f.Close()
		if ms := float64(time.Since(t0).Nanoseconds()) / 1e6; ms < bestWrite {
			bestWrite = ms
		}

		t1 := time.Now()
		rf, err := exr.OpenFile(path)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		rfb, _ := exr.AllocateChannels(rf.Header(0).Channels(), rf.Header(0).DataWindow())
		rd, err := exr.NewScanlineReader(rf)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		rd.SetFrameBuffer(rfb)
		if err := rd.ReadPixels(0, h-1); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		rf.Close()
		if ms := float64(time.Since(t1).Nanoseconds()) / 1e6; ms < bestRead {
			bestRead = ms
		}
	}

	fmt.Printf("write %s %.3f\n", codec, bestWrite)
	fmt.Printf("read %s %.3f\n", codec, bestRead)
}
