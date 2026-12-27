package exr

import (
	"bufio"
	"crypto/sha1"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mrjoshuak/go-openexr/half"
)

// TestConformancePizDecodesLongCodes reads a PIZ chunk the reference wrote
// whose Huffman codes are long enough to outrun one refill of the decoder's
// bit buffer, and requires the samples the reference reads from it.
//
// The other PIZ fixtures are a few thousand samples each, and their codes are
// too short to get there. This one is a single chunk of 393,216 samples from
// channels a decade apart in noise, the smallest image of that kind found to
// reach the defect reported in issue 8: the decoder came up short of a
// code with input still unread, stopped, and returned the chunk as decoded.
// Three quarters of this file's samples came back wrong, and no call returned
// an error.
//
// The expected value is the reference's own SHA-1 of the samples it decodes,
// as oiiotool --hash prints it: the native halfs, pixel by pixel, in the
// order of the transcript's "channel list:" line. A --dumpdata golden of this
// image would be several megabytes.
// scripts/gen-conformance-testdata.sh writes both files.
func TestConformancePizDecodesLongCodes(t *testing.T) {
	const name = "longcodes_half_piz"
	path := filepath.Join(conformanceDir, name+".exr")
	hashPath := filepath.Join(conformanceDir, name+".sha1")
	for _, p := range []string{path, hashPath} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("missing %s; run scripts/gen-conformance-testdata.sh", p)
		}
	}
	channels, want := parseReferenceHash(t, hashPath)

	got, w, h := readAllChannels(t, path)
	buf := make([]byte, 0, w*h*len(channels)*2)
	for i := 0; i < w*h; i++ {
		for _, ch := range channels {
			plane, ok := got[ch]
			if !ok {
				t.Fatalf("%s: the reference lists channel %s and the file read here has none", path, ch)
			}
			b := half.FromFloat64(plane[i]).Bits()
			buf = append(buf, byte(b), byte(b>>8))
		}
	}
	sum := sha1.Sum(buf)
	if have := strings.ToUpper(hex.EncodeToString(sum[:])); have != want {
		t.Errorf("%s: the %d samples decoded here hash to %s; the reference reads samples that hash to %s",
			path, w*h*len(channels), have, want)
	}
}

// parseReferenceHash reads the two lines scripts/gen-conformance-testdata.sh
// keeps from oiiotool: the channel order and the SHA-1 of the pixel data.
func parseReferenceHash(t *testing.T, path string) (channels []string, sum string) {
	t.Helper()

	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if rest, ok := strings.CutPrefix(line, "channel list:"); ok {
			for _, entry := range strings.Split(rest, ",") {
				name, _, _ := strings.Cut(strings.TrimSpace(entry), " ")
				channels = append(channels, name)
			}
		}
		if rest, ok := strings.CutPrefix(line, "SHA-1:"); ok {
			sum = strings.ToUpper(strings.TrimSpace(rest))
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if len(channels) == 0 || len(sum) != 40 {
		t.Fatalf("%s: want a channel list and a 40-digit SHA-1, have %v and %q", path, channels, sum)
	}
	return channels, sum
}
