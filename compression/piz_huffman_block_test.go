package compression

import (
	"encoding/binary"
	"errors"
	"fmt"
	"testing"
)

// A Huffman block whose header declares more stream than the block has.
//
// The reference refuses it before it decodes anything, on either path:
// `if (hufInfoBlockSize + nBytes > nCompressed)`, and after the table
// `if (nBits > 8 * nLeft)` or its fast-decoder twin. hufDecompressInto has the
// same check. PIZDecompress and PIZDecompressBytes used to parse the block
// themselves without it, and decoded these as long as the values came out
// before the bytes ran out; the file readers were not affected, because they
// go through hufDecompressInto.
var _ = hufRefRegister("declared stream longer than the block", func() []hufRefVector {
	var vs []hufRefVector
	for _, size := range hufRefSizes {
		fast := hufRefErr
		if size.filler == 0 {
			fast = hufRefNA
		}
		b := hufRefBookA().lits(3, size.filler).lit(0).lit(1).lit(2)
		present := 8 * len(b.stream.buf)
		for _, nBits := range []int{present + 1, present + 8, present + 64, 1 << 20, 0xffffffff} {
			v := hufRefVector{
				name: fmt.Sprintf("declared stream longer than the block/%s/%d bits of %d", size.name, nBits, present),
				nRaw: len(b.values), block: b.block(nBits),
				fast: fast, slow: hufRefErr, err: ErrHuffmanCorrupted,
			}
			// Past 128 bits the reference takes the fast decoder, whatever
			// the block's real size.
			if nBits > 128 {
				v.fast = hufRefErr
			}
			vs = append(vs, v)
		}
	}
	return vs
}()...)

// pizChunkAround wraps a Huffman block as a PIZ chunk with an empty bitmap.
func pizChunkAround(block []byte) []byte {
	chunk := binary.LittleEndian.AppendUint16(nil, pizBitmapSize) // minNonZero
	chunk = binary.LittleEndian.AppendUint16(chunk, 0)            // maxNonZero
	chunk = binary.LittleEndian.AppendUint32(chunk, uint32(len(block)))
	return append(chunk, block...)
}

// TestPIZDecompressDecodesItsHuffmanBlockAsTheReadersDo holds the exported
// PIZ entry points to every reference vector: they return an error exactly
// where hufDecompressInto does, and the same one.
func TestPIZDecompressDecodesItsHuffmanBlockAsTheReadersDo(t *testing.T) {
	entries := map[string]func(data []byte, width int) error{
		"PIZDecompress": func(data []byte, width int) error {
			_, err := PIZDecompress(data, width, 1, 1)
			return err
		},
		"PIZDecompressBytes": func(data []byte, width int) error {
			_, err := PIZDecompressBytes(data, width, 1, 1)
			return err
		},
	}
	for group, vectors := range hufRefGroups {
		for _, v := range vectors {
			if len(v.block) < hufBlockHeaderSize {
				continue // PIZ has its own answer for a block with no header
			}
			for name, decode := range entries {
				err := decode(pizChunkAround(v.block), v.nRaw)
				if v.err == nil && err != nil {
					t.Errorf("%s: %s: %s: err is %v, want none", group, v.name, name, err)
				}
				if v.err != nil && !errors.Is(err, v.err) {
					t.Errorf("%s: %s: %s: err is %v, want %v", group, v.name, name, err, v.err)
				}
			}
		}
	}
}
