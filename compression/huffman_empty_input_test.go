package compression

import (
	"errors"
	"slices"
	"testing"
)

// TestFastHufDecoderEmptyInputIsAnError pins what DecodeInto and Decode do
// when asked for values and given no bytes. DecodeInto used to return nil and
// leave the buffer as it found it, the one place this decoder reported success
// without writing what it was asked for. No codec calls either function; they
// are exported, so a caller outside this module may.
//
// The reference has no function of this shape to run. Its nearest answer is
// internal_huf_decompress with no block and a non-zero count, which is an
// error (huffman_reference_test.go, "no block, two wanted").
func TestFastHufDecoderEmptyInputIsAnError(t *testing.T) {
	d, err := GetFastHufDecoder([]int{1, 2, 2})
	if err != nil {
		t.Fatal(err)
	}
	defer PutFastHufDecoder(d)

	const stale = 0xbeef
	for name, data := range map[string][]byte{"nil": nil, "empty": {}} {
		got := []uint16{stale, stale, stale}
		if err := d.DecodeInto(data, got); !errors.Is(err, ErrHuffmanCorrupted) {
			t.Errorf("DecodeInto(%s): err is %v with the buffer left as %#x, want %v", name, err, got, ErrHuffmanCorrupted)
		}
		if values, err := d.Decode(data, 3); !errors.Is(err, ErrHuffmanCorrupted) || values != nil {
			t.Errorf("Decode(%s, 3) is %#x and %v, want nil and %v", name, values, err, ErrHuffmanCorrupted)
		}

		// Nothing asked for is nothing to get wrong.
		if err := d.DecodeInto(data, nil); err != nil {
			t.Errorf("DecodeInto(%s) into no buffer: %v", name, err)
		}
		if values, err := d.Decode(data, 0); err != nil || len(values) != 0 {
			t.Errorf("Decode(%s, 0) is %#x and %v, want no values and no error", name, values, err)
		}
	}

	// One byte is enough: symbol 0 is "1", and there are three of it here.
	got := []uint16{stale, stale, stale}
	if err := d.DecodeInto([]byte{0xe0}, got); err != nil || !slices.Equal(got, []uint16{0, 0, 0}) {
		t.Errorf("DecodeInto of 0xe0 is %#x and %v, want three zeros", got, err)
	}
}
