package compression

import (
	"errors"
	"fmt"
	"slices"
	"testing"
)

// The tests in this file hold FastHufDecoder to bit streams written out from
// the format's own rules, never by this package's encoder: the code book is a
// transcription of hufCanonicalCodeTable and the bits are laid down most
// significant first, as hufEncode's outputBits does.
//
// They exist because of a defect no round trip in this package could see. The
// decoder moved bits from its back buffer to its front buffer once per symbol.
// A move that emptied the back buffer could leave fewer bits in front than the
// next code needed while the rest of the input was still unread; the lookup
// then failed, the loop took the branch meant for end-of-stream padding, and
// DecodeIntoWithBits returned nil with the rest of the caller's buffer
// untouched. It takes a code of at least 18 bits to get there
// (TestFastHufDecoderShortestCodesThatComeUpShort), which the small images in
// the test corpus do not have and a 4096-pixel-wide chunk of real footage does.

// refCanonicalCodes assigns canonical codes as ImfHuf.cpp's
// hufCanonicalCodeTable does:
//
//	for (l = 58; l > 0; --l) { nc = (c + n[l]) >> 1; n[l] = c; c = nc; }
//	for (i = 0; i < HUF_ENCSIZE; ++i)
//	    if (l = hcode[i]) hcode[i] = l | (n[l]++ << 6);
func refCanonicalCodes(lengths []int) []uint64 {
	var n [59]uint64
	for _, l := range lengths {
		n[l]++
	}
	c := uint64(0)
	for l := 58; l > 0; l-- {
		nc := (c + n[l]) >> 1
		n[l] = c
		c = nc
	}
	codes := make([]uint64, len(lengths))
	for i, l := range lengths {
		if l == 0 {
			continue
		}
		codes[i] = n[l]
		n[l]++
	}
	return codes
}

// refBits writes a bit stream most significant bit first.
type refBits struct {
	buf []byte
	n   int
}

func (w *refBits) put(v uint64, bits int) {
	for i := bits - 1; i >= 0; i-- {
		if w.n%8 == 0 {
			w.buf = append(w.buf, 0)
		}
		if v>>uint(i)&1 == 1 {
			w.buf[w.n/8] |= 0x80 >> uint(w.n%8)
		}
		w.n++
	}
}

// hufLadder returns the code lengths 1, 2, ..., m-1, m, m: the complete code
// book with the longest codes a given maximum allows. Symbol 0 is one bit, so
// a run of it moves everything after it along the stream a bit at a time.
func hufLadder(m int) []int {
	lengths := make([]int, m+1)
	for i := range lengths {
		lengths[i] = min(i+1, m)
	}
	return lengths
}

// TestFastHufDecoderRefillsUntilACodeFits is the case from the report that
// found the defect (issue 8).
//
// With lengths 1, 2, ..., 25, 26, 26 the canonical rule gives symbol 25 the
// 26-bit code of all zeros: n[26] is 2, so start[26] = 0, and every shorter
// length starts at 1. Five of them are 130 zero bits, 17 bytes with 6 bits of
// padding.
//
// Two 64-bit words are loaded. After four symbols 104 bits are gone, 24 remain,
// and the one byte still unread holds the last two bits of the fifth code.
func TestFastHufDecoderRefillsUntilACodeFits(t *testing.T) {
	lengths := hufLadder(26)
	if codes := refCanonicalCodes(lengths); codes[25] != 0 || lengths[25] != 26 {
		t.Fatalf("symbol 25 has code %d of %d bits, want 26 zero bits", codes[25], lengths[25])
	}
	stream := make([]byte, 17)
	want := []uint16{25, 25, 25, 25, 25}

	t.Run("DecodeIntoWithBits", func(t *testing.T) {
		d, err := GetFastHufDecoderWithBounds(lengths, 0, 26)
		if err != nil {
			t.Fatal(err)
		}
		defer PutFastHufDecoder(d)

		got := make([]uint16, len(want))
		if err := d.DecodeIntoWithBits(stream, got, 130, 26); err != nil || !slices.Equal(got, want) {
			t.Fatalf("got %v, err %v, want %v", got, err, want)
		}
	})

	t.Run("DecodeInto", func(t *testing.T) {
		d, err := GetFastHufDecoderWithBounds(lengths, 0, 26)
		if err != nil {
			t.Fatal(err)
		}
		defer PutFastHufDecoder(d)

		got := make([]uint16, len(want))
		if err := d.DecodeInto(stream, got); err != nil || !slices.Equal(got, want) {
			t.Fatalf("got %v, err %v, want %v", got, err, want)
		}
	})
}

// TestFastHufDecoderShortestCodesThatComeUpShort is the shortest code book the
// single transfer could fail on.
//
// Model that refill as 64 bits in front and 64 behind, with one transfer
// whenever 32 or fewer are in front. Searching every sequence of code lengths,
// it reaches a state with fewer bits in front than the next code has only when
// some code is 18 bits or longer. These are the lengths, in order, of the
// shortest stream that gets there with an 18-bit maximum, and the unfixed
// decoder stopped at the last of them. With 17 bits there is no such stream.
func TestFastHufDecoderShortestCodesThatComeUpShort(t *testing.T) {
	seq := []int{
		18, 13, 18, 18, 13, 18, 18, 18, 13, 18, 18, 18, 13, 18,
		18, 18, 13, 18, 18, 18, 13, 18, 17, 18, 13, 18, 18,
	}
	lengths := hufLadder(18)
	codes := refCanonicalCodes(lengths)

	var w refBits
	var want []uint16
	lit := func(s int) {
		w.put(codes[s], lengths[s])
		want = append(want, uint16(s))
	}
	for _, l := range seq {
		lit(l - 1) // on the ladder, symbol l-1 has an l-bit code
	}
	// The stream goes on, so running out of input is not what stops a decoder.
	for range 20 {
		lit(0)
	}

	d, err := GetFastHufDecoderWithBounds(lengths, 0, 18)
	if err != nil {
		t.Fatal(err)
	}
	defer PutFastHufDecoder(d)
	got := make([]uint16, len(want))
	if err := d.DecodeIntoWithBits(w.buf, got, w.n, 65536); err != nil {
		t.Fatalf("DecodeIntoWithBits: %v", err)
	}
	if i := firstDifference(got, want); i >= 0 {
		t.Fatalf("value %d of %d is %d, want %d", i, len(want), got[i], want[i])
	}
}

// TestFastHufDecoderReadsLongCodesAtEveryAlignment puts long codes, and the
// eight-bit count that follows a run code, at every position relative to the
// decoder's 64-bit words, for code books up to the format's 58-bit limit.
//
// The run code is the highest symbol, as it is in a PIZ or DWA block, and here
// it is also one of the two longest codes, so its count is read when the front
// buffer is at its emptiest.
func TestFastHufDecoderReadsLongCodesAtEveryAlignment(t *testing.T) {
	for _, m := range []int{15, 22, 26, 33, 47, 58} {
		lengths := hufLadder(m)
		codes := refCanonicalCodes(lengths)
		long, rle := m-1, m

		for pad := 0; pad < 72; pad++ {
			name := fmt.Sprintf("max%d/pad%d", m, pad)

			var w refBits
			var want []uint16
			lit := func(s int) {
				w.put(codes[s], lengths[s])
				want = append(want, uint16(s))
			}
			run := func(count int) {
				w.put(codes[rle], lengths[rle])
				w.put(uint64(count), 8)
				for range count {
					want = append(want, want[len(want)-1])
				}
			}
			for range pad {
				lit(0)
			}
			for range 3 {
				lit(long)
				lit(long)
				run(3)
				lit(m - 2)
				lit(long)
				lit(m / 2)
				run(200)
				lit(long)
				lit(1)
				lit(long)
				lit(long)
				lit(long)
			}

			d, err := GetFastHufDecoderWithBounds(lengths, 0, m)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			got := make([]uint16, len(want))
			err = d.DecodeIntoWithBits(w.buf, got, w.n, rle)
			PutFastHufDecoder(d)
			if err != nil {
				t.Fatalf("%s: DecodeIntoWithBits: %v", name, err)
			}
			if i := firstDifference(got, want); i >= 0 {
				t.Fatalf("%s: DecodeIntoWithBits: value %d of %d is %d, want %d",
					name, i, len(want), got[i], want[i])
			}
		}
	}
}

// TestFastHufDecoderDecodeIntoReadsLongCodesAtEveryAlignment is the same sweep
// for DecodeInto, which has no run code.
func TestFastHufDecoderDecodeIntoReadsLongCodesAtEveryAlignment(t *testing.T) {
	for _, m := range []int{15, 22, 26, 33, 47, 58} {
		lengths := hufLadder(m)
		codes := refCanonicalCodes(lengths)
		long := m - 1

		for pad := 0; pad < 72; pad++ {
			var w refBits
			var want []uint16
			lit := func(s int) {
				w.put(codes[s], lengths[s])
				want = append(want, uint16(s))
			}
			for range pad {
				lit(0)
			}
			for range 4 {
				for _, s := range []int{long, long, m, m - 2, long, m / 2, long, 1, long, long} {
					lit(s)
				}
			}

			d, err := GetFastHufDecoderWithBounds(lengths, 0, m)
			if err != nil {
				t.Fatalf("max%d/pad%d: %v", m, pad, err)
			}
			got := make([]uint16, len(want))
			err = d.DecodeInto(w.buf, got)
			PutFastHufDecoder(d)
			if err != nil {
				t.Fatalf("max%d/pad%d: DecodeInto: %v", m, pad, err)
			}
			if i := firstDifference(got, want); i >= 0 {
				t.Fatalf("max%d/pad%d: DecodeInto: value %d of %d is %d, want %d",
					m, pad, i, len(want), got[i], want[i])
			}
		}
	}
}

// TestFastHufDecoderShortDecodeIsAnError requires an error whenever the stream
// gives out before the caller's buffer is full.
//
// The reference ends hufDecode with `if (out != oe) return
// EXR_ERR_OUT_OF_MEMORY;` (internal_huf.c). The callers here hand in a pooled
// buffer and run the inverse wavelet over all of it, so a short decode that
// returns nil passes another chunk's samples off as this one's, which is what
// docs/CONFORMANCE.md rule 4 rules out.
//
// Code book for lengths {1, 2, 3, 3}: symbol 0 = "1", 1 = "01", 2 = "000",
// 3 = "001" (see TestCanonicalCodesMatchImfHuf).
func TestFastHufDecoderShortDecodeIsAnError(t *testing.T) {
	lengths := []int{1, 2, 3, 3}
	const stale = 0xBEEF

	tests := []struct {
		name   string
		stream []byte
		nBits  int
		rle    int
		want   int // values the caller expects
	}{
		// 1 01 000 001: symbols 0, 1, 2, 3 in nine bits.
		{"the stream ends first", []byte{0xa0, 0x80}, 9, 65536, 6},
		// The same bytes, but the block says only the first three bits are code.
		{"the bit count ends first", []byte{0xa0, 0x80}, 3, 65536, 4},
		// 1 001 0000: symbol 0, the run code, and half of its count.
		{"a run count is cut off", []byte{0x90}, 8, 3, 4},
		{"there is no stream", nil, 0, 65536, 4},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, err := GetFastHufDecoderWithBounds(lengths, 0, 3)
			if err != nil {
				t.Fatal(err)
			}
			defer PutFastHufDecoder(d)

			got := make([]uint16, tt.want)
			for i := range got {
				got[i] = stale
			}
			err = d.DecodeIntoWithBits(tt.stream, got, tt.nBits, tt.rle)
			if !errors.Is(err, ErrHuffmanCorrupted) {
				t.Fatalf("err is %v with the buffer left as %#x, want ErrHuffmanCorrupted", err, got)
			}
		})
	}

	// The control: the same nine bits fill a buffer of four exactly, and an
	// empty buffer asks for nothing.
	d, err := GetFastHufDecoderWithBounds(lengths, 0, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer PutFastHufDecoder(d)
	got := make([]uint16, 4)
	if err := d.DecodeIntoWithBits([]byte{0xa0, 0x80}, got, 9, 65536); err != nil || !slices.Equal(got, []uint16{0, 1, 2, 3}) {
		t.Fatalf("control: got %v, err %v, want [0 1 2 3]", got, err)
	}
	if err := d.DecodeIntoWithBits(nil, nil, 0, 65536); err != nil {
		t.Fatalf("control: an empty buffer returned %v", err)
	}
}

// TestFastHufDecoderResetForgetsALoneFirstEntry holds a reused decoder to what
// a new one does.
//
// Reset cleared the lookup table up to the highest entry the last code book
// had used, and skipped the loop when that entry was 0. A code book whose one
// short code is 14 zero bits uses entry 0 and nothing else, so its entry
// outlived every later Reset of that decoder, and decoders are pooled.
//
// The stream here is "01", symbol 1 of the ladder, and then 14 zero bits,
// which are the start of that ladder's 20-bit code and not a code. A decoder
// that still held the old entry read them as the earlier book's symbol 7 and
// returned nil.
func TestFastHufDecoderResetForgetsALoneFirstEntry(t *testing.T) {
	lone := make([]int, 8)
	lone[7] = 14 // one code, 14 bits, canonical value 0
	ladder := hufLadder(20)
	stream := []byte{0x40, 0x00}

	resets := map[string]func(d *FastHufDecoder, lengths []int) error{
		"Reset": func(d *FastHufDecoder, lengths []int) error {
			return d.Reset(lengths)
		},
		"ResetWithBounds": func(d *FastHufDecoder, lengths []int) error {
			return d.ResetWithBounds(lengths, 0, len(lengths)-1)
		},
	}
	for name, reset := range resets {
		for _, reused := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/reused=%v", name, reused), func(t *testing.T) {
				// Not from the pool, so the decoder's history is only what is done here.
				d := fastHufDecoderPool.New().(*FastHufDecoder)
				if reused {
					if err := reset(d, lone); err != nil {
						t.Fatal(err)
					}
				}
				if err := reset(d, ladder); err != nil {
					t.Fatal(err)
				}
				got := make([]uint16, 2)
				err := d.DecodeIntoWithBits(stream, got, 16, 20)
				if !errors.Is(err, ErrHuffmanCorrupted) {
					t.Fatalf("got %v, err %v, want ErrHuffmanCorrupted", got, err)
				}
			})
		}
	}
}

func firstDifference(got, want []uint16) int {
	for i := range want {
		if got[i] != want[i] {
			return i
		}
	}
	return -1
}
