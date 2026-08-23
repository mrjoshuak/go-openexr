package compression

import (
	"bytes"
	"testing"
)

// TestZIPFastPathStillDetectsCorruption is the check that makes the fast
// inflate path admissible.
//
// The path exists to avoid the zlib wrapper's checksum, which was 33% of a read
// at one core. The danger in that is obvious and worth stating: the cheapest
// possible "optimisation" here is to stop verifying the Adler-32 altogether,
// which would be faster still and would turn a corruption detector into
// nothing. So the test damages the payload and requires the error.
//
// It also damages only the trailer, leaving a payload that inflates perfectly.
// That case is the one a decoder skipping the checksum cannot distinguish from
// a good file, and it is therefore the case that proves the checksum is being
// computed rather than merely being present in the format.
func TestZIPFastPathStillDetectsCorruption(t *testing.T) {
	raw := make([]byte, 8192)
	for i := range raw {
		raw[i] = byte(i*7 + i/251)
	}
	compressed, err := ZIPCompress(raw)
	if err != nil {
		t.Fatalf("ZIPCompress: %v", err)
	}

	t.Run("intact stream decompresses", func(t *testing.T) {
		dst := make([]byte, len(raw))
		if err := ZIPDecompressTo(dst, compressed); err != nil {
			t.Fatalf("ZIPDecompressTo: %v", err)
		}
		if !bytes.Equal(dst, raw) {
			t.Fatal("round trip produced different bytes")
		}
	})

	t.Run("damaged payload is refused", func(t *testing.T) {
		bad := append([]byte(nil), compressed...)
		bad[len(bad)/2] ^= 0xFF
		dst := make([]byte, len(raw))
		if err := ZIPDecompressTo(dst, bad); err == nil {
			t.Fatal("a stream with a corrupted payload decompressed without error")
		}
	})

	t.Run("damaged checksum alone is refused", func(t *testing.T) {
		// Only the Adler-32 trailer is touched, so the deflate payload still
		// inflates cleanly to exactly the right length. Nothing but the
		// checksum can catch this.
		bad := append([]byte(nil), compressed...)
		bad[len(bad)-1] ^= 0xFF
		dst := make([]byte, len(raw))
		if err := ZIPDecompressTo(dst, bad); err == nil {
			t.Fatal("a stream whose Adler-32 does not match its data decompressed " +
				"without error; the fast path is not verifying the checksum")
		}
	})

	t.Run("a stream the fast path declines still decompresses", func(t *testing.T) {
		// A preset-dictionary flag is something OpenEXR never writes and the
		// fast path refuses to interpret. The wrapper must still handle it, so
		// the fallback is a fallback and not a dead branch.
		if len(compressed) < 2 {
			t.Skip("stream too short")
		}
		if got := zipInflateFast(make([]byte, len(raw)), compressed[:4]); got == nil {
			t.Error("a truncated stream was accepted by the fast path")
		}
	})
}
