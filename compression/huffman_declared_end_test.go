package compression

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

// Blocks whose header declares a few bits fewer than their codes take up, so
// that the last code, or the count of a last run, runs past the declared end.
//
// The fast decoder never compares a code with the declared end; it reads
// until the output is full. hufDecode looks codes up while it has 14 bits or
// more in hand, without asking where the declared end is, and takes the
// declared end seriously only for what is left after that. So it reads a code
// across the end when the code starts 14 bits or more before the end of the
// stream's last byte, and refuses it otherwise.
//
// This decoder refused all of these from 1.4.39, when it began to count
// declared bits exactly. It now reads a code that starts inside the declared
// bits and ends in the stream's last byte, and the count of a run likewise:
// every bit of such a code is in the buffer, where the encoder put it. That
// takes in everything hufDecode reads, and the short codes it refuses only
// for having fewer than 14 bits in hand.
//
// Two things the fast decoder also does stay errors. A code that starts at or
// past the declared end is not read: if it were, the zero padding of a stream
// that is simply too short would be read as values. And nothing is read past
// the stream's last byte, where the fast decoder supplies zeros
// (docs/CONFORMANCE.md rule 4, and "values the stream does not hold" in
// huffman_reference_test.go).
var _ = hufRefRegister("a code across the declared end", func() []hufRefVector {
	var vs []hufRefVector
	for _, size := range []struct {
		name   string
		filler int // bytes of codes in front
	}{{"short", 0}, {"long", 17}} {
		long := size.filler > 0
		fastTakes := func(values []uint16) string {
			if !long {
				return hufRefNA
			}
			return hufRefOK(values)
		}
		add := func(name string, b *hufRefBlock, nBits int, fast, slow string, err error) {
			v := hufRefVector{
				name: "a code across the declared end/" + size.name + "/" + name,
				nRaw: len(b.values), block: b.block(nBits),
				fast: fast, slow: slow, err: err,
			}
			if err == nil {
				v.want = b.values
			}
			vs = append(vs, v)
		}

		// Book A, after a whole number of bytes: "1", "01", then "0000" in
		// bits 3 to 6 of the last byte.
		bookA := func() *hufRefBlock { return hufRefBookA().lits(3, 2*size.filler) }
		b := bookA().lit(0).lit(1).lit(3)
		end := b.stream.n
		add("a four-bit code with its last bit past the end", b, end-1,
			fastTakes(b.values), hufRefErr, nil)
		add("a four-bit code with only its first bit before the end", b, end-3,
			fastTakes(b.values), hufRefErr, nil)
		add("a four-bit code that starts at the end", b, end-4,
			fastTakes(b.values), hufRefErr, ErrHuffmanCorrupted)

		// The ladder to 16 bits, after a whole number of bytes of "01": three
		// of "1", then sixteen bits that end three bits into a byte. Symbol
		// 15 is sixteen zeros and symbol 14 is fourteen zeros and a one.
		ladder := func() *hufRefBlock { return hufRefBook(hufLadder(16)...).lits(1, 4*size.filler) }
		b = ladder().lit(0).lit(0).lit(0).lit(15)
		end = b.stream.n
		add("a 16-bit code with its last bit past the end", b, end-1,
			fastTakes(b.values), hufRefOK(b.values), nil)
		add("a 16-bit code with its last two bits past the end", b, end-2,
			fastTakes(b.values), hufRefOK(b.values), nil)
		// One bit fewer and the declared bits stop at a byte's end, so the
		// code's last three bits are in a byte the stream does not have. The
		// fast decoder puts zeros there, which is what they were.
		add("a 16-bit code with its last three bits in the next byte", b, end-3,
			fastTakes(b.values), hufRefErr, ErrHuffmanCorrupted)

		// The 15-bit code starts in one byte and ends two bytes on. With one
		// bit of it declared, the stream is over at the end of the first, and
		// the fast decoder's zeros make it the other code, symbol 15.
		b = ladder().lit(0).lit(0).lit(14)
		invented := append(slices.Clone(b.values[:len(b.values)-1]), 15)
		add("a 15-bit code that ends two bytes past the stream's last", b, b.stream.n-14,
			fastTakes(invented), hufRefErr, ErrHuffmanCorrupted)

		// Book A again: "01", the run code in bits 2 to 5, and a count of
		// five from bit 6, which leaves hufDecode 14 bits at the run code.
		b = bookA().lit(1).run(5)
		add("a run count with its last three bits past the end", b, b.stream.n-3,
			fastTakes(b.values), hufRefOK(b.values), nil)

		// "1", "001", the run code in bits 4 to 7, and the count in a byte
		// of its own.
		b = bookA().lit(0).lit(2).run(5)
		end = b.stream.n
		add("a run count with its last bit past the end", b, end-1,
			fastTakes(b.values), hufRefErr, nil)
		add("a run count with only its first bit before the end", b, end-7,
			fastTakes(b.values), hufRefErr, nil)
		// With the whole count gone the fast decoder reads a count of zero,
		// which it refuses.
		fastErr := hufRefNA
		if long {
			fastErr = hufRefErr
		}
		add("a run count that starts at the end", b, end-8,
			fastErr, hufRefErr, ErrHuffmanCorrupted)
	}
	return vs
}()...)

func TestFastHufDecoderReadsACodeAcrossTheDeclaredEnd(t *testing.T) {
	hufRefRun(t, "a code across the declared end")
}

// TestFastHufDecoderDeclaredEndAtEveryBit moves the declared end a bit at a
// time back from the true end of a stream, for final codes of every length up
// to the longest and at every alignment in a byte.
//
// The stream is some one-bit codes and then one code of the length under
// test, and the caller wants exactly those values. It decodes when that last
// code starts inside the declared bits and ends inside the last byte they
// reach, and is ErrHuffmanCorrupted otherwise. Bytes of ones follow the
// stream in the buffer: a decoder that read past the stream's last byte, or
// took what it found there for the rest of a code, would not get an error.
func TestFastHufDecoderDeclaredEndAtEveryBit(t *testing.T) {
	for _, m := range []int{3, 13, 14, 15, 16, 31, 58} {
		lengths := hufLadder(m)
		codes := refCanonicalCodes(lengths)
		d, err := GetFastHufDecoderWithBounds(lengths, 0, m)
		if err != nil {
			t.Fatal(err)
		}
		defer PutFastHufDecoder(d)

		for last := range m { // symbol m is the run code
			for lead := range 9 {
				var w refBits
				want := make([]uint16, 0, lead+1)
				for range lead {
					w.put(codes[0], lengths[0])
					want = append(want, 0)
				}
				w.put(codes[last], lengths[last])
				want = append(want, uint16(last))
				data := append(slices.Clone(w.buf), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff)

				for nBits := w.n; nBits > 0 && nBits >= w.n-70; nBits-- {
					startsInside := lead < nBits
					endsInLastByte := w.n <= 8*((nBits+7)/8)

					got := make([]uint16, len(want))
					err := d.DecodeIntoWithBits(data, got, nBits, m)
					name := fmt.Sprintf("codes to %d bits, %d one-bit codes and one of %d bits, %d of %d bits declared",
						m, lead, lengths[last], nBits, w.n)
					switch {
					case startsInside && endsInLastByte:
						if err != nil || !slices.Equal(got, want) {
							t.Fatalf("%s: got %v and %#x, want %#x", name, err, got, want)
						}
					case !errors.Is(err, ErrHuffmanCorrupted):
						t.Fatalf("%s: got %v and %#x, want %v", name, err, got, ErrHuffmanCorrupted)
					}
				}
			}
		}
	}
}
