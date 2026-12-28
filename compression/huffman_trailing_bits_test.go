package compression

import (
	"errors"
	"slices"
	"testing"
)

// Blocks whose header declares more bits than the values asked for take up.
//
// This decoder stops at the last value and does not read what follows. It
// returns every value asked for, and nil, whatever the rest of the declared
// bits are and however many there are. The vectors here put that on record as
// a decision; before them nothing held it in place.
//
// The reference's two decoders part ways on these blocks. hufDecode decodes
// every declared bit, so it finds out what the rest are: a value too many,
// part of a code, a run. It refuses all of them but a run of zero. The fast
// decoder stops at the last value, as this one does, and asks only whether
// the 64-bit words it has loaded cover the stream. So it reads a block with
// some tens of bits left over, returning the values this decoder returns, and
// refuses one with more; how many depends on where in a word the values
// happened to end. A build of the reference has the fast decoder on x86,
// x86-64 and Apple's clang, and uses it for a block of more than 128 bits.
//
// The vectors are of three kinds, and a build of the reference reads only the
// first and the last:
//
//   - A few bits left over in a block of more than 128 bits. The fast decoder
//     reads it and hufDecode refuses it. docs/CONFORMANCE.md rule 3 says a
//     file a conforming reader recovers is recovered here, so it is read.
//   - The same in a block of 128 bits or fewer, 160 bits left over in a block
//     of either size, and bits declared with no values wanted. No reference
//     decoder reads these. They are read here because nothing separates them
//     from the first kind but how the fast decoder's words happened to load,
//     and copying that would be copying an accident.
//   - A run of zero after the last value, which adds nothing. Both reference
//     decoders accept it.
//
// Every vector's want is the values asked for and nothing else. That is what
// keeps the reading inside rule 4: no value is made up and none is left
// unwritten. What it gives up is a check: a damaged block that happens to
// yield its values early is returned as good data. Reading every declared
// bit, as hufDecode does, is the stricter rule, and it would refuse the first
// kind.
var _ = hufRefRegister("bits after the last value", func() []hufRefVector {
	var vs []hufRefVector
	for _, size := range []struct {
		name   string
		filler int // four-bit codes in front: 34 make 136 bits, a whole number of bytes
	}{{"short", 0}, {"long", 34}} {
		long := size.filler > 0
		fastTakes := func(values []uint16) string {
			if !long {
				return hufRefNA
			}
			return hufRefOK(values)
		}
		// The values wanted, six bits past a byte boundary.
		body := func() *hufRefBlock {
			return hufRefBookA().lits(3, size.filler).lit(0).lit(1).lit(2)
		}
		wanted := body().values

		add := func(name string, b *hufRefBlock, nBits int, fast, slow string) {
			vs = append(vs, hufRefVector{
				name: "bits after the last value/" + size.name + "/" + name,
				nRaw: len(wanted), block: b.block(nBits),
				fast: fast, slow: slow, want: wanted,
			})
		}

		b := body().lit(0)
		add("one more value", b, b.stream.n,
			fastTakes(wanted), hufRefErr)

		// 160 bits more, which is a block for the fast decoder whatever came
		// before, and more than it lets through.
		b = body().lits(3, 40)
		add("forty more values", b, b.stream.n,
			hufRefErr, hufRefErr)

		// Two zero bits of padding follow the values. Zeros are the start of
		// two codes and are not one.
		b = body()
		add("one bit of the padding counted", b, b.stream.n+1,
			fastTakes(wanted), hufRefErr)
		add("the padding counted", b, b.stream.n+2,
			fastTakes(wanted), hufRefErr)

		b = body().raw(0, 2) // to the end of the byte, so no padding follows
		add("the start of a code", b, b.stream.n,
			fastTakes(wanted), hufRefErr)

		// The run code, with none or half of the count it needs.
		b = body().raw(1, 4)
		add("a run code with no count", b, b.stream.n,
			fastTakes(wanted), hufRefErr)
		b = body().raw(1, 4).raw(0, 4)
		add("a run code with half a count", b, b.stream.n,
			fastTakes(wanted), hufRefErr)

		// A run of zero repeats nothing, here as anywhere.
		b = body().run(0)
		add("a run of zero", b, b.stream.n,
			fastTakes(wanted), hufRefOK(wanted))
		b = body().run(0).run(0)
		add("two runs of zero", b, b.stream.n,
			fastTakes(wanted), hufRefOK(wanted))
		b = body().run(0).lit(0)
		add("a run of zero and one more value", b, b.stream.n,
			fastTakes(wanted), hufRefErr)

		// A whole run, with nowhere to put it. The test below reads this
		// block again with room for one of its three.
		b = body().run(3)
		add("a run of three", b, b.stream.n,
			fastTakes(wanted), hufRefErr)
	}

	// No values wanted. This decoder returns before it looks at the block's
	// bits, whatever is declared. hufDecode reads what is declared and finds
	// a value, or a run with nothing to repeat.
	none := func(name string, b *hufRefBlock, fast, slow string) {
		vs = append(vs, hufRefVector{
			name: "bits after the last value/nothing wanted/" + name,
			nRaw: 0, block: b.block(b.stream.n),
			fast: fast, slow: slow, want: []uint16{},
		})
	}
	none("no bits", hufRefBookA(), hufRefNA, hufRefOK(nil))
	none("one value", hufRefBookA().lit(0), hufRefNA, hufRefErr)
	none("forty values", hufRefBookA().lits(3, 40), hufRefErr, hufRefErr)
	none("a run of zero", hufRefBookA().raw(1, 4).raw(0, 8), hufRefNA, hufRefErr)
	return vs
}()...)

func TestFastHufDecoderStopsAtTheLastValue(t *testing.T) {
	hufRefRun(t, "bits after the last value")
}

// TestFastHufDecoderDoesNotReadARunAfterTheLastValue records the oddest thing
// that stopping at the last value leads to. A run of three that starts where
// the output ends is never read, and the block returns nil. Read with room
// for one more value, the same run starts inside the output and passes its
// end by two, which is ErrHuffmanOverflow. hufDecode refuses the block both
// ways.
func TestFastHufDecoderDoesNotReadARunAfterTheLastValue(t *testing.T) {
	for _, filler := range []int{0, 34} {
		b := hufRefBookA().lits(3, filler).lit(0).lit(1).lit(2).run(3)
		block := b.block(b.stream.n)
		values := len(b.values) - 3

		after := make([]uint16, values)
		if err := hufDecompressInto(block, after); err != nil || !slices.Equal(after, b.values[:values]) {
			t.Errorf("%d values before the run, the run after the last value: got %v and %#x, want nil and %#x",
				values, err, after, b.values[:values])
		}

		across := hufDecompressInto(block, make([]uint16, values+1))
		if !errors.Is(across, ErrHuffmanOverflow) {
			t.Errorf("%d values before the run, the run across the last value: got %v, want %v",
				values, across, ErrHuffmanOverflow)
		}

		// A run that fits is not in question.
		got := make([]uint16, values+3)
		if err := hufDecompressInto(block, got); err != nil || !slices.Equal(got, b.values) {
			t.Errorf("%d values before the run: with room for it, got %v and %#x", values, err, got)
		}
	}
}
