package compression

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

// TestPIZEncoderOutputIsAcceptedByTheDecoder puts what this package's encoder
// writes through its own decoder, for inputs chosen to reach the corners of
// the Huffman block: no values to speak of, one distinct value, long runs of
// a value up to the last sample, and code books with codes far longer than a
// lookup table holds.
//
// The decoder refuses blocks it once let through, so it matters that none of
// them is one the encoder writes. Beyond the round trip, each block is held to
// the three things the decoder now checks: its code lengths are a complete
// prefix code, its bit count is the sum of its codes' lengths and no more or
// less, and it has no bytes after them.
func TestPIZEncoderOutputIsAcceptedByTheDecoder(t *testing.T) {
	rng := rand.New(rand.NewSource(8))
	longest := 0

	check := func(name string, data []uint16, width int) {
		t.Helper()
		height := len(data) / width
		compressed, err := PIZCompress(data, width, height, 1)
		if err != nil {
			t.Fatalf("%s: PIZCompress: %v", name, err)
		}

		// The path the exported functions take.
		got, err := PIZDecompress(compressed, width, height, 1)
		if err != nil {
			t.Fatalf("%s: PIZDecompress: %v", name, err)
		}
		if !slices.Equal(got, data) {
			t.Fatalf("%s: PIZDecompress returned other values (first difference at %d)", name, firstDifference(got, data))
		}

		// The path the file readers take.
		channels := []PIZChannel{{Size: 1, NX: width, NY: height}}
		raw := make([]byte, 2*len(data))
		for i, v := range data {
			binary.LittleEndian.PutUint16(raw[2*i:], v)
		}
		packed, err := PIZCompressBytesChannels(raw, channels)
		if err != nil {
			t.Fatalf("%s: PIZCompressBytesChannels: %v", name, err)
		}
		unpacked, err := PIZDecompressBytesChannels(packed, channels)
		if err != nil {
			t.Fatalf("%s: PIZDecompressBytesChannels: %v", name, err)
		}
		if !slices.Equal(unpacked, raw) {
			t.Fatalf("%s: PIZDecompressBytesChannels returned other bytes", name)
		}

		for _, chunk := range [][]byte{compressed, packed} {
			longest = max(longest, pizCheckHuffmanBlock(t, name, chunk, len(data)))
		}
	}

	// From one sample up, at every width that divides the count.
	for n := 1; n <= 12; n++ {
		for width := 1; width <= n; width++ {
			if n%width != 0 {
				continue
			}
			same := make([]uint16, n)
			check(fmt.Sprintf("%d zeros, %d wide", n, width), same, width)

			for i := range same {
				same[i] = 0xffff
			}
			check(fmt.Sprintf("%d of 0xffff, %d wide", n, width), same, width)

			random := make([]uint16, n)
			for i := range random {
				random[i] = uint16(rng.Intn(1 << 16))
			}
			check(fmt.Sprintf("%d random, %d wide", n, width), random, width)

			few := make([]uint16, n)
			for i := range few {
				few[i] = uint16(rng.Intn(3))
			}
			check(fmt.Sprintf("%d of three values, %d wide", n, width), few, width)
		}
	}

	// Long runs: one value throughout, and with a different one first, in
	// the middle, and last, so that a run ends on the final sample or one
	// short of it.
	for _, dim := range [][2]int{{1, 300}, {300, 1}, {127, 33}, {1, 70000}} {
		width, n := dim[0], dim[0]*dim[1]
		for _, value := range []uint16{0, 1, 0xffff} {
			data := make([]uint16, n)
			for i := range data {
				data[i] = value
			}
			check(fmt.Sprintf("%dx%d of %#x", dim[0], dim[1], value), data, width)
			for _, at := range []int{0, n / 2, n - 2, n - 1} {
				odd := slices.Clone(data)
				odd[at] = value ^ 0x00ff
				check(fmt.Sprintf("%dx%d of %#x with another at %d", dim[0], dim[1], value, at), odd, width)
			}
		}
	}

	// Random data of every character: flat, a few values, a ramp, noise.
	for i := range 80 {
		width := 1 + rng.Intn(80)
		height := 1 + rng.Intn(80)
		data := make([]uint16, width*height)
		switch i % 4 {
		case 0:
			for j := range data {
				data[j] = uint16(rng.Intn(1 << 16))
			}
		case 1:
			values := 1 + rng.Intn(6)
			for j := range data {
				data[j] = uint16(rng.Intn(values) * 9973)
			}
		case 2:
			step := rng.Intn(50)
			for j := range data {
				data[j] = uint16(j * step)
			}
		case 3:
			// Runs of random length, the last one cut off by the end.
			for j := 0; j < len(data); {
				value, run := uint16(rng.Intn(1<<16)), 1+rng.Intn(400)
				for ; run > 0 && j < len(data); run, j = run-1, j+1 {
					data[j] = value
				}
			}
		}
		check(fmt.Sprintf("random %d: %dx%d", i, width, height), data, width)
	}

	// The longest codes. A column one sample wide is not transformed, so the
	// samples are the Huffman symbols, and symbol counts of 1, 2, 3, 5, 8 and
	// so on, each the sum of the two before it, make the tree a chain with a
	// level for every symbol.
	for _, symbols := range []int{13, 14, 15, 16, 20, 27} {
		var data []uint16
		a, b := 1, 2
		for s := range symbols {
			for range a {
				data = append(data, uint16(s))
			}
			a, b = b, a+b
		}
		rng.Shuffle(len(data), func(i, j int) { data[i], data[j] = data[j], data[i] })
		before := longest
		longest = 0
		check(fmt.Sprintf("%d symbols with Fibonacci counts", symbols), data, 1)
		if longest < symbols-1 {
			t.Errorf("%d symbols with Fibonacci counts: the longest code is %d bits, want %d or more",
				symbols, longest, symbols-1)
		}
		longest = max(longest, before)
	}
	if longest <= fastHufTableBits {
		t.Errorf("the longest code in any block was %d bits, so nothing here left the lookup table", longest)
	}
}

// pizCheckHuffmanBlock finds the Huffman block in a PIZ chunk and checks it
// against what the block itself says. It returns the longest code length.
func pizCheckHuffmanBlock(t *testing.T, name string, chunk []byte, values int) int {
	t.Helper()
	minNonZero := int(binary.LittleEndian.Uint16(chunk[0:]))
	maxNonZero := int(binary.LittleEndian.Uint16(chunk[2:]))
	pos := 4
	if minNonZero <= maxNonZero {
		pos += maxNonZero - minNonZero + 1
	}
	size := int(binary.LittleEndian.Uint32(chunk[pos:]))
	block := chunk[pos+4:]
	if size != len(block) {
		t.Fatalf("%s: the Huffman block is said to be %d bytes and %d follow", name, size, len(block))
	}

	im := int(binary.LittleEndian.Uint32(block[0:]))
	iM := int(binary.LittleEndian.Uint32(block[4:]))
	tableLength := int(binary.LittleEndian.Uint32(block[8:]))
	nBits := int(binary.LittleEndian.Uint32(block[12:]))

	lengths, tableBytes, err := unpackHufTableRange(block[hufBlockHeaderSize:], im, iM)
	if err != nil {
		t.Fatalf("%s: the code-length table does not unpack: %v", name, err)
	}
	if tableBytes != tableLength {
		t.Fatalf("%s: the table is said to be %d bytes and unpacks from %d", name, tableLength, tableBytes)
	}

	// Complete: the codes' shares of the code space add up to all of it.
	longest := slices.Max(lengths)
	var used uint64
	for _, l := range lengths {
		if l > 0 {
			used += 1 << (longest - l)
		}
	}
	if used != 1<<longest {
		t.Fatalf("%s: the codes take up %d of %d at %d bits, so the book is not complete", name, used, uint64(1)<<longest, longest)
	}

	decoded := make([]uint16, values)
	if err := hufDecompressInto(block, decoded); err != nil {
		t.Fatalf("%s: hufDecompressInto: %v", name, err)
	}
	sum := 0
	for _, v := range decoded {
		sum += lengths[v]
	}
	if sum != nBits {
		t.Fatalf("%s: the block declares %d bits and its %d values take %d", name, nBits, values, sum)
	}
	if stream := len(block) - hufBlockHeaderSize - tableBytes; stream != (nBits+7)/8 {
		t.Fatalf("%s: %d bits are %d bytes and the stream is %d", name, nBits, (nBits+7)/8, stream)
	}
	return longest
}
