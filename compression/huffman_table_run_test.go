package compression

import "testing"

// A code-length table packs runs of unused symbols: 59 to 62 stand for two to
// five zeros, and 63 with an eight-bit count for six or more. These vectors
// are tables whose run goes past the last symbol the block's header names.
//
// Both of the reference's decoders refuse them. The fast decoder says "Run
// beyond end of table". hufUnpackEncTable returns an error too, and
// internal_huf_decompress drops it; what refuses the block on that path is
// hufBuildDecTable, which is handed code lengths that were never made into
// codes and finds two of them in one table entry. This decoder used to stop
// the run at the last symbol and decode.
//
// The last vector is what the dropped error costs the reference: a table with
// one code and a bad run, and a bit count that makes hufDecode read the table's
// own bytes as the stream. It returns success and a value. That is not a
// reading of the block, so it is refused here like the others.

// hufRefTable packs code-length table tokens, each a value and its width.
func hufRefTable(tokens ...[2]int) []byte {
	var w refBits
	for _, t := range tokens {
		w.put(uint64(t[0]), t[1])
	}
	return w.buf
}

var _ = hufRefRegister("table run past the last symbol", func() []hufRefVector {
	six := func(v int) [2]int { return [2]int{v, 6} }
	eight := func(v int) [2]int { return [2]int{v, 8} }

	// Symbols 0 to 3 are "1", "01", "000" and "001". Every symbol after them,
	// the run code included, is unused, and the tokens say so.
	book := func(last int, tokens ...[2]int) *hufRefBlock {
		lengths := make([]int, last+1)
		copy(lengths, []int{1, 2, 3, 3})
		b := hufRefBook(lengths...)
		b.table = hufRefTable(append([][2]int{six(1), six(2), six(3), six(3)}, tokens...)...)
		return b
	}

	var vs []hufRefVector
	for _, size := range []struct {
		name   string
		filler int // three-bit codes in front
	}{{"short", 0}, {"long", 44}} {
		fastErr := hufRefErr
		fastOK := func(values []uint16) string { return hufRefOK(values) }
		if size.filler == 0 {
			fastErr = hufRefNA
			fastOK = func([]uint16) string { return hufRefNA }
		}

		for _, tt := range []struct {
			name   string
			last   int
			tokens [][2]int
			ok     bool
		}{
			// From symbol 4, two zeros end on symbol 5 and six on symbol 9.
			{"two zeros end on it", 5, [][2]int{six(59)}, true},
			{"two zeros pass it by one", 4, [][2]int{six(59)}, false},
			{"five zeros pass it by four", 4, [][2]int{six(62)}, false},
			{"six zeros end on it", 9, [][2]int{six(63), eight(0)}, true},
			{"six zeros pass it by one", 8, [][2]int{six(63), eight(0)}, false},
			{"261 zeros pass it", 8, [][2]int{six(63), eight(255)}, false},
		} {
			b := book(tt.last, tt.tokens...).lits(2, size.filler).lit(0).lit(1).lit(2).lit(3)
			v := hufRefVector{
				name: "table run past the last symbol/" + size.name + "/" + tt.name,
				nRaw: len(b.values), block: b.block(b.stream.n),
				fast: fastErr, slow: hufRefErr, err: ErrHuffmanCorrupted,
			}
			if tt.ok {
				v.fast, v.slow, v.want, v.err = fastOK(b.values), hufRefOK(b.values), b.values, nil
			}
			vs = append(vs, v)
		}
	}

	// Lengths 0, 0, 0, 15, then two zeros from symbol 4 of 4. The table is the
	// bytes 00 00 0f ec; fifteen bits of that are fifteen zeros, the one code.
	b := hufRefBook(0, 0, 0, 15, 0)
	b.table = hufRefTable(six(0), six(0), six(0), six(15), six(59))
	vs = append(vs, hufRefVector{
		name: "table run past the last symbol/the table read as the stream",
		nRaw: 1, block: b.block(15),
		fast: hufRefNA, slow: hufRefOK([]uint16{3}), err: ErrHuffmanCorrupted,
	})
	return vs
}()...)

func TestHufTableRunPastTheLastSymbolIsAnError(t *testing.T) {
	hufRefRun(t, "table run past the last symbol")
}
