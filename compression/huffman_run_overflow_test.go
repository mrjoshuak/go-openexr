package compression

import "testing"

// A run that passes the last value the caller expects.
//
// Both of the reference's decoders refuse it: hufDecode in getCode,
// `if (out + cs > oe) return EXR_ERR_CORRUPT_CHUNK;`, and the fast decoder as
// "Symbol run beyond expected output buffer length". This decoder used to cut
// the run off at the end of the buffer and return nil, which no encoder's
// output needs: the reference counts a run off the values it is given, and
// this package's encoder writes none. A run that ends on the last value is
// well formed, and is among the vectors in huffman_reference_test.go.
var _ = hufRefRegister("run past the end", func() []hufRefVector {
	var vs []hufRefVector
	for _, size := range hufRefSizes {
		fast := hufRefErr
		if size.filler == 0 {
			fast = hufRefNA
		}
		room := size.filler + 6 // the fillers, a 2, and five more of it

		for _, over := range []int{1, 200} {
			b := hufRefBookA().lits(3, size.filler).lit(2).run(5 + over)
			vs = append(vs, hufRefVector{
				name: "run past the end/" + size.name + "/by " + map[int]string{1: "one", 200: "two hundred"}[over],
				nRaw: room, block: b.block(b.stream.n),
				fast: fast, slow: hufRefErr, err: ErrHuffmanOverflow,
			})
		}

		b := hufRefBookA().lits(3, size.filler).lit(2).run(9).lit(1)
		vs = append(vs, hufRefVector{
			name: "run past the end/" + size.name + "/with a value after it",
			nRaw: room, block: b.block(b.stream.n),
			fast: fast, slow: hufRefErr, err: ErrHuffmanOverflow,
		})
	}
	return vs
}()...)

func TestFastHufDecoderRunPastTheEndIsAnError(t *testing.T) {
	hufRefRun(t, "run past the end")
}
