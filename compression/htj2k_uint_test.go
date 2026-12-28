package compression

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// uintChunk returns 16x4 samples in two UINT channels, using all 32 bits, and
// the chunk this package writes for them.
func uintChunk(t *testing.T) (channels []HTJ2KChannelInfo, src, chunk []byte) {
	t.Helper()
	for _, name := range []string{"id", "mask"} {
		channels = append(channels, HTJ2KChannelInfo{
			Type: HTJ2KPixelTypeUint, Width: 16, Height: 4, XSampling: 1, YSampling: 1, Name: name})
	}
	src = make([]byte, 16*4*2*4)
	for i := 0; i < len(src)/4; i++ {
		binary.LittleEndian.PutUint32(src[i*4:], uint32(i)*0x08040201+429497)
	}
	chunk, err := HTJ2KCompress(src, 4, channels, 128)
	if err != nil {
		t.Fatal(err)
	}
	return channels, src, chunk
}

// nltSegment is one NLT marker segment for signed 32-bit samples.
func nltSegment(component uint16, transform byte) []byte {
	return []byte{0xFF, 0x76, 0, 6, byte(component >> 8), byte(component), 0x9F, transform}
}

// replaceNLT swaps a chunk's NLT segments for the given ones.
func replaceNLT(t *testing.T, chunk []byte, segments ...[]byte) []byte {
	t.Helper()
	cs, _, err := HTJ2KExtractCodestream(chunk)
	if err != nil {
		t.Fatal(err)
	}
	out := append([]byte{}, chunk[:len(chunk)-len(cs)+2]...) // through SOC
	pos, removed := 2, 0
	for binary.BigEndian.Uint16(cs[pos:]) != 0xFF90 {
		next := pos + 2 + int(binary.BigEndian.Uint16(cs[pos+2:]))
		if binary.BigEndian.Uint16(cs[pos:]) == 0xFF76 {
			removed++
		} else {
			out = append(out, cs[pos:next]...)
		}
		pos = next
	}
	if removed != 2 {
		t.Fatalf("this package wrote %d NLT segments for two UINT channels, want 2", removed)
	}
	out = append(out, bytes.Join(segments, nil)...)
	return append(out, cs[pos:]...)
}

// TestHTJ2KUintNeedsThePointTransform: a UINT channel is readable only if its
// component is under the binary complement transform, by its own NLT segment or
// by the one for all components.
func TestHTJ2KUintNeedsThePointTransform(t *testing.T) {
	const all = 0xFFFF
	channels, src, chunk := uintChunk(t)
	for _, tc := range []struct {
		name     string
		segments [][]byte
		readable bool
	}{
		{"none, as the reference writes it", nil, false},
		{"one per component, as this package writes it", [][]byte{nltSegment(0, 3), nltSegment(1, 3)}, true},
		{"one for all", [][]byte{nltSegment(all, 3)}, true},
		{"one component left out", [][]byte{nltSegment(0, 3)}, false},
		{"another transform", [][]byte{nltSegment(all, 2)}, false},
		{"all, then an exception", [][]byte{nltSegment(all, 3), nltSegment(1, 0)}, false},
		{"an exception, then all", [][]byte{nltSegment(1, 0), nltSegment(all, 3)}, false},
		{"none for all, then each", [][]byte{nltSegment(all, 0), nltSegment(0, 3), nltSegment(1, 3)}, true},
		{"each, then none for all", [][]byte{nltSegment(0, 3), nltSegment(1, 3), nltSegment(all, 0)}, true},
	} {
		in := replaceNLT(t, chunk, tc.segments...)
		got, whole := HTJ2KDecompress(in, len(src), channels)
		_, partial := HTJ2KDecompressPartial(in, channels, nil)
		_, _, float := HTJ2KDecompressFloat(in, channels)
		for _, err := range []error{whole, partial, float} {
			if tc.readable && err != nil {
				t.Errorf("%s: %v", tc.name, err)
			}
			if !tc.readable && !errors.Is(err, ErrHTJ2KUnsupported) {
				t.Errorf("%s: got %v, want ErrHTJ2KUnsupported", tc.name, err)
			}
		}
		if tc.readable && !bytes.Equal(got, src) {
			t.Errorf("%s: the samples changed", tc.name)
		}
	}

	// A FLOAT channel beside it is not what decides, nor is a file without
	// UINT channels refused for lacking a segment.
	channels[0].Type = HTJ2KPixelTypeFloat
	in := replaceNLT(t, chunk, nltSegment(0, 3))
	if _, err := HTJ2KDecompress(in, len(src), channels); !errors.Is(err, ErrHTJ2KUnsupported) {
		t.Errorf("FLOAT with the transform beside UINT without: got %v, want ErrHTJ2KUnsupported", err)
	}
	channels[1].Type = HTJ2KPixelTypeFloat
	if err := htj2kCheckUint(nil, channels, []uint16{0, 1}); err != nil {
		t.Errorf("no UINT channel: %v", err)
	}
}
