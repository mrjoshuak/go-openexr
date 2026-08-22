package exr

import (
	"bytes"
	"os"
	"testing"
)

// TestIDManifestMatchesTheReferenceTool decodes a manifest the reference wrote
// and checks every field against what exrmanifest prints for the same file.
//
// The expected values below are transcribed from that tool's output, not from
// this decoder's. That distinction is the whole value of the test: the wire
// format is undocumented, so this package's reading of it is a hypothesis, and
// the only thing that can falsify a hypothesis about someone else's bytes is
// someone else's reader.
//
// exrmanifest exr/testdata/11.deep.exr prints:
//
//	channels  : id
//	hashScheme: MurmurHash3_32
//	encoding  : id
//	lifetime  : stable
//	               model         material
//	    523461226  circle/medium blue
//	    683859976  circle/small  blue
//	    1552124883 blob/medium   yellow
//	    2202049807 blob/small    green
//	    2303547305 blob/small    blue
//	    2433329986 circle/big    yellow
//	    2698909330 blob/small    yellow
//	    3182339638 circle/small  green
//	    3236172513 blob/big      white
//	    3626859046 blob/big      yellow
//	    3739501011 circle/small  yellow
//
//	channels  : particleid
//	hashScheme: none
//	...
func TestIDManifestMatchesTheReferenceTool(t *testing.T) {
	raw, err := os.ReadFile("testdata/11.deep.exr")
	if err != nil {
		t.Skipf("corpus file not present: %v", err)
	}
	f, err := Open(bytes.NewReader(raw), int64(len(raw)))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	m, err := ReadIDManifest(f, 0)
	if err != nil {
		t.Fatalf("ReadIDManifest: %v", err)
	}
	if m == nil {
		t.Fatal("the corpus file carries an idManifest attribute and none was read")
	}
	if len(m.Groups) != 2 {
		t.Fatalf("decoded %d groups, exrmanifest shows 2", len(m.Groups))
	}

	g := m.Groups[0]
	if len(g.Channels) != 1 || g.Channels[0] != "id" {
		t.Errorf("group 0 channels %v, want [id]", g.Channels)
	}
	if got := g.Components; len(got) != 2 || got[0] != "model" || got[1] != "material" {
		t.Errorf("group 0 components %v, want [model material]", got)
	}
	if g.HashScheme != "MurmurHash3_32" {
		t.Errorf("group 0 hashScheme %q, want MurmurHash3_32", g.HashScheme)
	}
	if g.Encoding != "id" {
		t.Errorf("group 0 encoding %q, want id", g.Encoding)
	}

	want := []struct {
		id         uint32
		model, mat string
	}{
		{523461226, "circle/medium", "blue"},
		{683859976, "circle/small", "blue"},
		{1552124883, "blob/medium", "yellow"},
		{2202049807, "blob/small", "green"},
		{2303547305, "blob/small", "blue"},
		{2433329986, "circle/big", "yellow"},
		{2698909330, "blob/small", "yellow"},
		{3182339638, "circle/small", "green"},
		{3236172513, "blob/big", "white"},
		{3626859046, "blob/big", "yellow"},
		{3739501011, "circle/small", "yellow"},
	}
	if len(g.Mapping) != len(want) {
		t.Fatalf("group 0 holds %d entries, exrmanifest shows %d", len(g.Mapping), len(want))
	}
	for i, w := range want {
		e := g.Mapping[i]
		if e.ID != w.id {
			t.Errorf("entry %d has ID %d, exrmanifest shows %d; the IDs are stored "+
				"as deltas from the previous one, so a wrong accumulator is wrong "+
				"from the second row onward", i, e.ID, w.id)
			continue
		}
		if len(e.Text) != 2 || e.Text[0] != w.model || e.Text[1] != w.mat {
			t.Errorf("entry %d (ID %d) is %v, exrmanifest shows [%s %s]",
				i, e.ID, e.Text, w.model, w.mat)
		}
	}

	// The second group exists and names the other channel. Its hash scheme is
	// "none", which is what the reference writes for a channel whose IDs
	// identify nothing by name — the group legitimately has no components.
	g2 := m.Groups[1]
	if len(g2.Channels) != 1 || g2.Channels[0] != "particleid" {
		t.Errorf("group 1 channels %v, want [particleid]", g2.Channels)
	}
	if g2.HashScheme != "none" {
		t.Errorf("group 1 hashScheme %q, want none", g2.HashScheme)
	}
}

// TestIDManifestRefusesDamagedPayloads checks that the decoder reports a
// malformed manifest rather than returning a partly-filled one.
//
// A manifest is metadata a pipeline routes on: a silently truncated table means
// a compositor selects the wrong object, which is worse than an error and much
// harder to trace back here.
func TestIDManifestRefusesDamagedPayloads(t *testing.T) {
	t.Run("too short for the size prefix", func(t *testing.T) {
		if _, err := DecodeIDManifest([]byte{1, 2, 3}); err == nil {
			t.Error("a three-byte manifest decoded")
		}
	})

	t.Run("not zlib", func(t *testing.T) {
		bad := make([]byte, 16)
		bad[0] = 8 // claims eight uncompressed bytes
		if _, err := DecodeIDManifest(bad); err == nil {
			t.Error("a manifest whose payload is not zlib decoded")
		}
	})

	t.Run("size prefix disagrees with the payload", func(t *testing.T) {
		raw, err := os.ReadFile("testdata/11.deep.exr")
		if err != nil {
			t.Skipf("corpus file not present: %v", err)
		}
		f, err := Open(bytes.NewReader(raw), int64(len(raw)))
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		attr := f.Header(0).Get(idManifestAttrName)
		if attr == nil {
			t.Skip("no manifest in the corpus file")
		}
		payload, ok := attr.Value.([]byte)
		if !ok {
			t.Skip("manifest is not held as raw bytes")
		}
		damaged := append([]byte(nil), payload...)
		damaged[0] ^= 0xFF // corrupt the declared uncompressed size
		if _, err := DecodeIDManifest(damaged); err == nil {
			t.Error("a manifest whose declared size disagrees with its payload " +
				"decoded; that size is the only redundancy the format carries")
		}
	})
}
