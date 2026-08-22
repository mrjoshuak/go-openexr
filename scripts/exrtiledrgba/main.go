// Command exrtiledrgba writes a mipmapped tiled RGBA file with the convenience
// writer, so the gate can hand it to libOpenEXR.
//
//	exrtiledrgba <out.exr>
//
// The content is a checkerboard for a reason that matters to what the gate can
// conclude: level 1 of a checkerboard is uniform 0.5 under a box filter and is
// 0 or 1 under point sampling, so a reference tool reading level 1 can tell a
// filtered pyramid from a decimated one. A gradient could not.
package main

import (
	"fmt"
	"image"
	"os"

	"github.com/mrjoshuak/go-openexr/exr"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: exrtiledrgba <out.exr>")
		os.Exit(2)
	}
	const w, h, tile = 64, 64, 16

	img := exr.NewRGBAImage(image.Rect(0, 0, w, h))
	for y := 0; y < h; y++ {
		for x := 0; x < w; x++ {
			v := float32((x + y) % 2)
			img.SetRGBA(x, y, v, v, v, 1)
		}
	}

	f, err := os.Create(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer f.Close()

	out, err := exr.NewTiledRGBAOutputFile(f, w, h, tile, tile, true)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := out.WriteRGBA(img); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println("wrote", os.Args[1])
}
