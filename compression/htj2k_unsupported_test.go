package compression

import (
	"errors"
	"strings"
	"testing"
)

// TestHTJ2KChannelMixIsUnsupported: a chunk whose channel list the format
// allows and this package cannot decode is told apart from a corrupt one. On
// the way out the same lists are refused in the same words, but not with a
// sentinel about decoding.
func TestHTJ2KChannelMixIsUnsupported(t *testing.T) {
	ch := func(name string, typ, xs, ys int) HTJ2KChannelInfo {
		return HTJ2KChannelInfo{Type: typ, Width: 8 / xs, Height: 8 / ys, XSampling: xs, YSampling: ys, Name: name}
	}
	for _, tc := range []struct {
		channels []HTJ2KChannelInfo
		says     string
	}{
		{[]HTJ2KChannelInfo{ch("A", HTJ2KPixelTypeHalf, 1, 1), ch("Z", HTJ2KPixelTypeFloat, 1, 1)},
			"htj2k: mixed HALF and 32-bit channels not supported"},
		{[]HTJ2KChannelInfo{ch("BY", HTJ2KPixelTypeHalf, 2, 2), ch("Y", HTJ2KPixelTypeHalf, 1, 1)},
			`htj2k: channel "BY" is subsampled (2x2); only 1x1 sampling is supported`},
	} {
		src, err := htj2kWrap([]uint16{0, 1}, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, whole := HTJ2KDecompress(src, 0, tc.channels)
		_, partial := HTJ2KDecompressPartial(src, tc.channels, nil)
		for _, err := range []error{whole, partial} {
			if !errors.Is(err, ErrHTJ2KUnsupported) || !strings.HasSuffix(err.Error(), tc.says) {
				t.Errorf("decoding: got %v, want ErrHTJ2KUnsupported saying %q", err, tc.says)
			}
		}
		_, err = HTJ2KCompress(make([]byte, 8*8*8), 8, tc.channels, 128)
		if err == nil || err.Error() != tc.says {
			t.Errorf("encoding: got %v, want %q", err, tc.says)
		}
	}
}
