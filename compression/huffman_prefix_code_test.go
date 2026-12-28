package compression

import (
	"errors"
	"slices"
	"testing"
)

// Code-length tables that do not make a prefix code.
//
// The format gives each symbol a length and leaves the codes to a rule
// (hufCanonicalCodeTable). An encoder's lengths come from a Huffman tree and
// the rule turns those into a prefix code. Other lengths it turns into codes
// that sit inside one another, or into more codes than a length can number,
// and a stream under such a book has no one reading.
//
// What the reference does with them depends on where the collision is.
// hufBuildDecTable refuses a book when a code of 14 bits or fewer is involved,
// and a code too large for its length. Two colliding codes that are both
// longer than 14 bits it does not notice: hufDecode takes whichever symbol
// comes first. The fast decoder numbers the codes by a rule of its own that
// agrees with the format's only for a complete book, and does not look for
// either fault: on these it refuses ("Overrun"), or decodes under its own
// numbering, or reads the codes that happen to be sound.
//
// So no book here is refused by every reference path, and none is read the
// same way by two. This decoder used to build its tables from whatever the
// rule produced and decode what it could. It now refuses all of them when it
// builds the table, since there is no saying what their streams mean. Books
// that merely leave codes unused are a prefix code and stay accepted; they
// are vectors in huffman_reference_test.go, and two more are here.
var _ = hufRefRegister("not a prefix code", func() []hufRefVector {
	var vs []hufRefVector
	add := func(name string, b *hufRefBlock, nRaw int, fast, slow string, err error) {
		v := hufRefVector{
			name: "not a prefix code/" + name, nRaw: nRaw, block: b.block(b.stream.n),
			fast: fast, slow: slow, err: err,
		}
		if err == nil {
			v.want = b.values
		}
		vs = append(vs, v)
	}

	for _, size := range hufRefSizes {
		long := size.filler > 0
		pick := func(short, long_ string) string {
			if long {
				return long_
			}
			return short
		}
		n := 4 + 2*size.filler // two-bit codes; past 128 bits when long

		// Symbols 1, 2 and 3 are "00", "01" and "10", and symbol 0 is "1",
		// the first bit of "10". The stream uses only "00" and "01".
		b := hufRefBook(1, 2, 2, 2, 0)
		for range n / 2 {
			b.lit(1).lit(2)
		}
		add(size.name+"/a one-bit code inside a two-bit code", b, n,
			pick(hufRefNA, hufRefErr), hufRefErr, ErrHuffmanInvalidCode)

		// Symbol 1 is "00" and symbol 0 is "0". The fast decoder reads the
		// zeros two at a time.
		b = hufRefBook(1, 2, 0).raw(0, 2*n)
		add(size.name+"/a one-bit code that starts a two-bit code", b, n,
			pick(hufRefNA, hufRefOK(slices.Repeat([]uint16{1}, n))), hufRefErr, ErrHuffmanInvalidCode)

		// Symbol 1 is sixteen zeros and symbol 0 is fifteen. Neither is short
		// enough for hufBuildDecTable to see, and hufDecode reads fifteen.
		b = hufRefBook(15, 16, 0).raw(0, 15*n)
		add(size.name+"/a 15-bit code that starts a 16-bit code", b, n,
			pick(hufRefNA, hufRefErr), hufRefOK(make([]uint16, n)), ErrHuffmanInvalidCode)

		// The same two long codes under three two-bit ones, of which "00"
		// starts both. The stream is "01" and "10", symbols 1 and 2 by the
		// format's rule; the fast decoder's own numbering makes them 0 and 1.
		b = hufRefBook(2, 2, 2, 15, 16, 0)
		for range n / 2 {
			b.lit(1).lit(2)
		}
		add(size.name+"/a two-bit code that starts two long ones", b, n,
			pick(hufRefNA, hufRefOK(slices.Repeat([]uint16{0, 1}, n/2))), hufRefErr, ErrHuffmanInvalidCode)

		// 32769 codes of fifteen bits, one more than there are. The last is
		// numbered 32768, which is sixteen bits. hufBuildDecTable checks for
		// that; the fast decoder does not, and reads the codes that do fit.
		lengths := make([]int, 1<<15+2)
		for i := range 1<<15 + 1 {
			lengths[i] = 15
		}
		b = hufRefBook(lengths...)
		for range n / 2 {
			b.lit(1).lit(5)
		}
		add(size.name+"/more 15-bit codes than fifteen bits number", b, n,
			pick(hufRefNA, hufRefOK(b.values)), hufRefErr, ErrHuffmanInvalidCode)

		// Still a prefix code: three of the eight three-bit codes, and
		// nothing shorter for the odd one to run into.
		b = hufRefBook(3, 3, 3, 0)
		for range n / 2 {
			b.lit(0).lit(2).lit(1)
		}
		add(size.name+"/three three-bit codes and no others", b, len(b.values),
			pick(hufRefNA, hufRefErr), hufRefOK(b.values), nil)

		// Still a prefix code: one code, of fifteen bits.
		b = hufRefBook(0, 0, 15, 0).lits(2, n)
		add(size.name+"/one 15-bit code and no others", b, len(b.values),
			pick(hufRefNA, hufRefErr), hufRefOK(b.values), nil)
	}
	return vs
}()...)

func TestFastHufDecoderRefusesWhatIsNotAPrefixCode(t *testing.T) {
	hufRefRun(t, "not a prefix code")
}

// hufIsPrefixCode asks the question hufStartingCodes answers, the slow way:
// it numbers the codes by the reference's rule and compares every pair.
func hufIsPrefixCode(lengths []int) bool {
	codes := refCanonicalCodes(lengths)
	for a, la := range lengths {
		if la == 0 {
			continue
		}
		if codes[a]>>la != 0 {
			return false // more bits than its length
		}
		for b, lb := range lengths {
			if a == b || lb < la {
				continue
			}
			if codes[b]>>(lb-la) == codes[a] {
				return false // a starts b, or is b
			}
		}
	}
	return true
}

// TestHufStartingCodesKnowsAPrefixCode checks the table builders against
// hufIsPrefixCode for every table of six lengths from none to five, which
// takes in each way a short book can go wrong, and for the same shapes moved
// up past the 14 bits the lookup table holds.
func TestHufStartingCodesKnowsAPrefixCode(t *testing.T) {
	const symbols, longest = 6, 5

	check := func(lengths []int) {
		t.Helper()
		want := hufIsPrefixCode(lengths)

		d, err := GetFastHufDecoder(lengths)
		if (err == nil) != want || (err != nil && !errors.Is(err, ErrHuffmanInvalidCode)) {
			t.Fatalf("lengths %v: Reset returned %v, and a prefix code is %v", lengths, err, want)
		}
		if err == nil {
			PutFastHufDecoder(d)
		}

		d, err = GetFastHufDecoderWithBounds(lengths, 0, len(lengths)-1)
		if (err == nil) != want || (err != nil && !errors.Is(err, ErrHuffmanInvalidCode)) {
			t.Fatalf("lengths %v: ResetWithBounds returned %v, and a prefix code is %v", lengths, err, want)
		}
		if err == nil {
			PutFastHufDecoder(d)
		}
	}

	lengths := make([]int, symbols)
	shifted := make([]int, symbols)
	valid, invalid := 0, 0
	for n := 0; ; n++ {
		// n in base longest+1 is the table
		rest := n
		for i := range lengths {
			lengths[i] = rest % (longest + 1)
			rest /= longest + 1
		}
		if rest != 0 {
			break
		}
		check(lengths)
		if hufIsPrefixCode(lengths) {
			valid++
		} else {
			invalid++
		}

		// Every length 12 bits longer: the same collisions, with none of
		// the codes short enough for the lookup table.
		for i, l := range lengths {
			shifted[i] = 0
			if l > 0 {
				shifted[i] = l + 12
			}
		}
		check(shifted)
	}
	if valid == 0 || invalid == 0 {
		t.Fatalf("%d tables were prefix codes and %d were not; the check needs both", valid, invalid)
	}
}
