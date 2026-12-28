package compression

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
)

// The vectors in this file and its neighbours are Huffman blocks that were run
// through the reference's own decoders, and each one records what they did.
//
// OpenEXR decodes a block with one of two functions (internal_huf.c,
// internal_huf_decompress). fasthuf_decode takes blocks of more than 128 bits
// when the library was built by Apple clang or for x86; hufDecode takes
// everything else, which is every block on other targets, arm64 Linux among
// them. The two disagree about malformed input, so a vector carries a verdict
// for each, and "na" where the fast decoder is never asked.
//
// A Go test cannot call C, so the verdicts are on record here and
// scripts/hufref/run.sh is what checks the record: it compiles the reference's
// file as it is, runs every vector through both decoders and fails if one of
// them does not do what its vector says. Run it after changing a vector, with
//
//	scripts/hufref/run.sh
//
// What this decoder is held to, vector by vector, is the want or err beside
// the verdicts, and why it differs from a reference decoder where it does is
// said next to the vectors concerned.

var hufRefDump = flag.String("hufref.dump", "",
	"write the reference vectors to this file, for scripts/hufref/run.sh")

// A reference decoder's verdict, in the notation scripts/hufref prints.
const (
	hufRefNA  = "na"  // not run: the fast decoder, for 128 bits or fewer
	hufRefErr = "err" // any error
)

// hufRefOK is a decoder that succeeded and wrote these values.
func hufRefOK(values []uint16) string {
	var sb strings.Builder
	sb.WriteString("ok:")
	for _, v := range values {
		fmt.Fprintf(&sb, "%04x", v)
	}
	return sb.String()
}

type hufRefVector struct {
	name  string
	nRaw  int    // values the caller expects
	block []byte // header, packed code lengths, coded bits

	fast, slow string // fasthuf_decode and hufDecode, as scripts/hufref ran them

	want []uint16 // what this decoder returns,
	err  error    // or the error it returns
}

func (v hufRefVector) run(t *testing.T) {
	const stale = 0xbeef
	got := make([]uint16, v.nRaw)
	for i := range got {
		got[i] = stale
	}
	err := hufDecompressInto(v.block, got)
	switch {
	case v.err != nil:
		if !errors.Is(err, v.err) {
			t.Errorf("err is %v with the buffer left as %#x, want %v", err, got, v.err)
		}
	case err != nil:
		t.Errorf("err is %v, want %#x", err, v.want)
	case !slices.Equal(got, v.want):
		t.Errorf("got %#x, want %#x", got, v.want)
	}
}

// hufRefGroups holds every vector, by the behavior it pins. Each file adds its
// own, so that the dump for scripts/hufref has all of them.
var hufRefGroups = map[string][]hufRefVector{}

func hufRefRegister(group string, vectors ...hufRefVector) bool {
	hufRefGroups[group] = append(hufRefGroups[group], vectors...)
	return true
}

// hufRefRun holds this decoder to one group's vectors.
func hufRefRun(t *testing.T, group string) {
	t.Helper()
	vectors := hufRefGroups[group]
	if len(vectors) == 0 {
		t.Fatalf("no vectors registered as %q", group)
	}
	for _, v := range vectors {
		t.Run(v.name, v.run)
	}
}

// hufRefBlock writes one Huffman block as internal_huf_compress lays it out,
// from the format's rules and not with this package's encoder. Symbols count
// from 0 and the last one is the run code, as it is in a PIZ or DWA block.
type hufRefBlock struct {
	lengths []int
	codes   []uint64
	table   []byte   // the packed lengths, when they are not six bits a symbol
	stream  refBits  // the coded bits
	values  []uint16 // what they say
}

func hufRefBook(lengths ...int) *hufRefBlock {
	return &hufRefBlock{lengths: lengths, codes: refCanonicalCodes(lengths)}
}

// hufRefBookA is the code book most vectors use:
//
//	0 = "1"   1 = "01"   2 = "001"   3 = "0000"   4, the run code = "0001"
func hufRefBookA() *hufRefBlock { return hufRefBook(1, 2, 3, 4, 4) }

// hufRefLong is how many four-bit codes put a block past 128 bits, which is
// where the reference changes decoder.
const hufRefLong = 33

// sizes names the two blocks most vectors come in: one hufDecode always
// takes, and one long enough for the fast decoder.
var hufRefSizes = []struct {
	name   string
	filler int // four-bit codes in front
}{
	{"short", 0},
	{"long", hufRefLong},
}

func (b *hufRefBlock) lit(s int) *hufRefBlock {
	b.stream.put(b.codes[s], b.lengths[s])
	b.values = append(b.values, uint16(s))
	return b
}

func (b *hufRefBlock) lits(s, n int) *hufRefBlock {
	for range n {
		b.lit(s)
	}
	return b
}

// run writes the run code and its eight-bit count.
func (b *hufRefBlock) run(count int) *hufRefBlock {
	rle := len(b.lengths) - 1
	b.stream.put(b.codes[rle], b.lengths[rle])
	b.stream.put(uint64(count), 8)
	for range count {
		b.values = append(b.values, b.values[len(b.values)-1])
	}
	return b
}

// raw writes bits that are not a symbol of the book.
func (b *hufRefBlock) raw(v uint64, bits int) *hufRefBlock {
	b.stream.put(v, bits)
	return b
}

// block returns the block with nBits in its header as the stream's length.
func (b *hufRefBlock) block(nBits int) []byte {
	table := b.table
	if table == nil {
		var w refBits
		for _, l := range b.lengths {
			w.put(uint64(l), hufEncBits)
		}
		table = w.buf
	}
	out := make([]byte, hufBlockHeaderSize, hufBlockHeaderSize+len(table)+len(b.stream.buf))
	binary.LittleEndian.PutUint32(out[0:], 0)
	binary.LittleEndian.PutUint32(out[4:], uint32(len(b.lengths)-1))
	binary.LittleEndian.PutUint32(out[8:], uint32(len(table)))
	binary.LittleEndian.PutUint32(out[12:], uint32(nBits))
	out = append(out, table...)
	return append(out, b.stream.buf...)
}

// TestHufReferenceVectors holds this decoder to every vector on record, and
// with -hufref.dump writes them out for scripts/hufref/run.sh.
func TestHufReferenceVectors(t *testing.T) {
	var all []hufRefVector
	for _, vectors := range hufRefGroups {
		all = append(all, vectors...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].name < all[j].name })

	var dump strings.Builder
	for i, v := range all {
		if i > 0 && all[i-1].name == v.name {
			t.Fatalf("two vectors are named %q", v.name)
		}
		t.Run(v.name, v.run)
		fmt.Fprintf(&dump, "%s\t%d\t%s\t%s\t%s\n", v.name, v.nRaw, hex.EncodeToString(v.block), v.fast, v.slow)
	}
	if *hufRefDump == "" {
		return
	}
	if err := os.WriteFile(*hufRefDump, []byte(dump.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

// What follows needed no change to this decoder: blocks both reference
// decoders take, and blocks one of them refuses that are accepted here
// because the other reads them and there is only one thing they can mean.

var _ = hufRefRegister("well formed", func() []hufRefVector {
	var vs []hufRefVector
	for _, size := range hufRefSizes {
		fast := func(values []uint16) string {
			if size.filler == 0 {
				return hufRefNA
			}
			return hufRefOK(values)
		}

		b := hufRefBookA().lits(3, size.filler).lit(0).lit(1).lit(2).lit(3)
		vs = append(vs, hufRefVector{
			name: "well formed/" + size.name + "/literals", nRaw: len(b.values), block: b.block(b.stream.n),
			fast: fast(b.values), slow: hufRefOK(b.values), want: b.values,
		})

		b = hufRefBookA().lits(3, size.filler).lit(2).run(5).lit(1)
		vs = append(vs, hufRefVector{
			name: "well formed/" + size.name + "/a run", nRaw: len(b.values), block: b.block(b.stream.n),
			fast: fast(b.values), slow: hufRefOK(b.values), want: b.values,
		})

		b = hufRefBookA().lits(3, size.filler).lit(2).run(5)
		vs = append(vs, hufRefVector{
			name: "well formed/" + size.name + "/a run to the last value", nRaw: len(b.values), block: b.block(b.stream.n),
			fast: fast(b.values), slow: hufRefOK(b.values), want: b.values,
		})
	}

	// A block too short for a header is an empty one, to the reference and here.
	vs = append(vs,
		hufRefVector{name: "well formed/no block, nothing wanted", nRaw: 0,
			fast: hufRefOK(nil), slow: hufRefOK(nil), want: []uint16{}},
		hufRefVector{name: "well formed/no block, two wanted", nRaw: 2,
			fast: hufRefErr, slow: hufRefErr, err: ErrHuffmanCorrupted},
	)
	return vs
}()...)

// A run of zero repeats the last value no times. hufDecode reads it that way;
// the fast decoder calls it an invalid run length. No encoder writes one, but
// it can mean only one thing, so it is accepted (docs/CONFORMANCE.md rule 3).
// A run with no value before it is refused by all three.
var _ = hufRefRegister("run of zero", func() []hufRefVector {
	var vs []hufRefVector
	for _, size := range hufRefSizes {
		fastErr := hufRefErr
		if size.filler == 0 {
			fastErr = hufRefNA
		}

		b := hufRefBookA().lits(3, size.filler).lit(2).run(0).lit(1)
		vs = append(vs, hufRefVector{
			name: "run of zero/" + size.name + "/between two values", nRaw: len(b.values), block: b.block(b.stream.n),
			fast: fastErr, slow: hufRefOK(b.values), want: b.values,
		})

		b = hufRefBookA()
		b.raw(b.codes[4], 4).raw(0, 8).lits(3, size.filler).lit(2)
		vs = append(vs, hufRefVector{
			name: "run of zero/" + size.name + "/before any value", nRaw: len(b.values), block: b.block(b.stream.n),
			fast: fastErr, slow: hufRefErr, err: ErrHuffmanCorrupted,
		})

		b = hufRefBookA()
		b.raw(b.codes[4], 4).raw(2, 8).lits(3, size.filler).lit(2)
		vs = append(vs, hufRefVector{
			name: "run of zero/" + size.name + "/a run of two before any value", nRaw: len(b.values) + 2, block: b.block(b.stream.n),
			fast: fastErr, slow: hufRefErr, err: ErrHuffmanCorrupted,
		})
	}
	return vs
}()...)

// A code book may leave codes unused. hufDecode decodes with it and fails
// only on a stream that uses one of them; the fast decoder refuses the book
// outright ("Overrun"), and refuses every book with a 58-bit code as well,
// because it leaves the longest length out of its symbol count. What the
// stream means does not depend on either, so both books are accepted.
var _ = hufRefRegister("code book with gaps", func() []hufRefVector {
	var vs []hufRefVector
	// 0 = "00", 1 = "01", 2 = "10"; "11" is no code, and the run code has none.
	for _, size := range hufRefSizes {
		fastErr := hufRefErr
		if size.filler == 0 {
			fastErr = hufRefNA
		}

		b := hufRefBook(2, 2, 2, 0).lits(1, 2*size.filler).lit(0).lit(1).lit(2)
		vs = append(vs, hufRefVector{
			name: "code book with gaps/" + size.name + "/unused code not in the stream", nRaw: len(b.values), block: b.block(b.stream.n),
			fast: fastErr, slow: hufRefOK(b.values), want: b.values,
		})

		b = hufRefBook(2, 2, 2, 0).lits(1, 2*size.filler).lit(0).raw(3, 2).lit(2)
		vs = append(vs, hufRefVector{
			name: "code book with gaps/" + size.name + "/unused code in the stream", nRaw: len(b.values) + 1, block: b.block(b.stream.n),
			fast: fastErr, slow: hufRefErr, err: ErrHuffmanCorrupted,
		})
	}

	for _, m := range []int{57, 58} {
		b := hufRefBook(hufLadder(m)...)
		for range 3 {
			b.lit(m - 1).lit(0).lit(m - 2).lit(m / 2)
		}
		fast := hufRefOK(b.values)
		if m == 58 {
			fast = hufRefErr
		}
		vs = append(vs, hufRefVector{
			name: fmt.Sprintf("code book with gaps/%d-bit codes", m), nRaw: len(b.values), block: b.block(b.stream.n),
			fast: fast, slow: hufRefOK(b.values), want: b.values,
		})
	}
	return vs
}()...)

// The fast decoder reads zeros where the stream has run out, so on the builds
// that use it a block that stops early decodes to values nobody wrote. That is
// what docs/CONFORMANCE.md rule 4 forbids whatever the reference does: these
// are errors here, as they are to hufDecode.
var _ = hufRefRegister("values the stream does not hold", func() []hufRefVector {
	var vs []hufRefVector
	for _, size := range hufRefSizes {
		// Three values wanted beyond the last one coded. The padding and the
		// zeros after it read as "0000", symbol 3.
		b := hufRefBookA().lits(3, size.filler).lit(1).lit(2).lit(0)
		fast := hufRefNA
		if size.filler > 0 {
			fast = hufRefOK(append(slices.Clone(b.values), 3, 3, 3))
		}
		vs = append(vs, hufRefVector{
			name: "values the stream does not hold/" + size.name + "/three more wanted", nRaw: len(b.values) + 3, block: b.block(b.stream.n),
			fast: fast, slow: hufRefErr, err: ErrHuffmanCorrupted,
		})

		// The last three bytes are gone and the bit count says so. They held
		// six "0000" codes, which is what the fast decoder puts back.
		b = hufRefBookA().lits(3, size.filler).lit(1).lit(2).lit(0).lits(3, 6)
		block := b.block(b.stream.n - 24)
		fast = hufRefNA
		if size.filler > 0 {
			fast = hufRefOK(b.values)
		}
		vs = append(vs, hufRefVector{
			name: "values the stream does not hold/" + size.name + "/three bytes cut off", nRaw: len(b.values), block: block[:len(block)-3],
			fast: fast, slow: hufRefErr, err: ErrHuffmanCorrupted,
		})
	}
	return vs
}()...)

// Three one-bit codes are one too many. hufDecode refuses the book; the fast
// decoder never notices the third and decodes with the first two. This
// decoder has always refused it, when it builds its lookup table.
var _ = hufRefRegister("too many codes", func() []hufRefVector {
	var vs []hufRefVector
	for _, size := range hufRefSizes {
		b := hufRefBook(1, 1, 1, 0).lits(0, 4*size.filler).lit(0).lit(1).lit(0)
		fast := hufRefNA
		if size.filler > 0 {
			fast = hufRefOK(b.values)
		}
		vs = append(vs, hufRefVector{
			name: "too many codes/" + size.name, nRaw: len(b.values), block: b.block(b.stream.n),
			fast: fast, slow: hufRefErr, err: ErrHuffmanInvalidCode,
		})
	}
	return vs
}()...)

func TestFastHufDecoderRunOfZeroIsNoRun(t *testing.T) {
	hufRefRun(t, "run of zero")
}

func TestFastHufDecoderCodeBookWithGaps(t *testing.T) {
	hufRefRun(t, "code book with gaps")
}

func TestFastHufDecoderDoesNotReadPastTheStream(t *testing.T) {
	hufRefRun(t, "values the stream does not hold")
}
