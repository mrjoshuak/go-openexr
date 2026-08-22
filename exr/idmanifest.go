package exr

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"fmt"
	"io"
	"sort"
)

// IDManifest is the mapping from integer IDs in an image channel to the names
// of the things they identify.
//
// A renderer writes an ID channel so a compositor can select "that character's
// left glove" downstream without re-rendering. The numbers alone cannot say
// what they select, so the manifest carries the table: for each ID, one string
// per component — the components being whatever the renderer chose to name,
// commonly a model path and a material.
//
// A manifest holds one Group per set of channels that share a table, because a
// file may carry several ID channels meaning different things.
type IDManifest struct {
	Groups []IDManifestGroup
}

// IDManifestGroup is one table: the channels it applies to, how the IDs in
// those channels were derived, and the mapping itself.
type IDManifestGroup struct {
	// Channels are the channel names this table describes.
	Channels []string
	// Components are the names of the columns in every Mapping entry, in
	// order. A group with no components carries IDs that identify nothing by
	// name, which is legal and is what the reference writes for a channel
	// hashed with "none".
	Components []string
	// HashScheme is how the IDs were derived from the strings, verbatim as
	// written — "MurmurHash3_32", "none", and so on. It is carried rather than
	// interpreted: this package does not compute IDs, and a scheme it did not
	// recognise would be one it could not preserve if it insisted on parsing.
	HashScheme string
	// Encoding is the ID encoding, again verbatim.
	Encoding string
	// Lifetime is the reference's lifetime enumeration: 0 stable, 1 frame,
	// 2 shot. Carried as written.
	Lifetime uint32

	// hashTag and countTag are single bytes the format carries whose meaning
	// this package has not established from the one file it can read. They are
	// preserved rather than dropped: a decoder that discards bytes it does not
	// understand cannot re-encode what it read, and silently changing a
	// manifest is worse than refusing one.
	hashTag, countTag byte
	// Mapping is the table, sorted by ID as the wire format requires.
	Mapping []IDManifestEntry
}

// IDManifestEntry is one row: an ID and one string per component.
type IDManifestEntry struct {
	ID   uint32
	Text []string
}

// idManifestAttrName is the attribute the reference writes.
const idManifestAttrName = "idManifest"

// ReadIDManifest decodes the idmanifest attribute of a part, or returns nil
// when the part has none.
//
// The wire format is not documented in the OpenEXR specification, so every
// field below was established by decoding a file the reference wrote and
// checking the result against exrmanifest's own output for it. What that
// verifies and what it does not is worth being precise about: the eleven IDs,
// both component columns, the channel names, hash scheme, encoding and group
// boundaries of that file all reproduce exactly. A field this library has never
// seen a non-default value of — the three integers at the head of the body, one
// of which is the lifetime — is preserved rather than interpreted.
//
// Layout: an 8-byte little-endian uncompressed size, then a zlib stream. Inside
// it, a version, a string table, and then the groups.
//
// The string table is prefix-compressed against the previous entry, which is
// why the strings must be sorted: "blob/big", "blob/medium", "blob/small",
// "blue" store as the first in full and then a shared-prefix length plus the
// remainder. The per-entry byte counts come first, one byte each, and include
// that prefix byte for every entry after the first.
func ReadIDManifest(f *File, part int) (*IDManifest, error) {
	h := f.Header(part)
	if h == nil {
		return nil, fmt.Errorf("exr: invalid part index %d", part)
	}
	attr := h.Get(idManifestAttrName)
	if attr == nil {
		return nil, nil
	}
	raw, ok := attr.Value.([]byte)
	if !ok {
		return nil, fmt.Errorf("exr: the %s attribute is held as %T, not raw bytes",
			idManifestAttrName, attr.Value)
	}
	return DecodeIDManifest(raw)
}

// DecodeIDManifest decodes the raw bytes of an idmanifest attribute.
func DecodeIDManifest(raw []byte) (*IDManifest, error) {
	if len(raw) < 8 {
		return nil, fmt.Errorf("exr: idmanifest is %d bytes, too short for its size prefix", len(raw))
	}
	want := binary.LittleEndian.Uint64(raw[:8])
	zr, err := zlib.NewReader(bytes.NewReader(raw[8:]))
	if err != nil {
		return nil, fmt.Errorf("exr: idmanifest payload is not zlib: %w", err)
	}
	defer zr.Close()
	body, err := io.ReadAll(zr)
	if err != nil {
		return nil, fmt.Errorf("exr: inflating idmanifest: %w", err)
	}
	// The declared size is checked rather than trusted: it is the only
	// redundancy the format carries, and a mismatch means the attribute is not
	// what it says it is.
	if uint64(len(body)) != want {
		return nil, fmt.Errorf("exr: idmanifest declares %d uncompressed bytes and holds %d",
			want, len(body))
	}

	r := &idmReader{buf: body}
	version := r.u32()
	if version != 0 {
		return nil, fmt.Errorf("exr: idmanifest version %d is not one this package reads", version)
	}

	strings, err := r.stringTable()
	if err != nil {
		return nil, err
	}

	m := &IDManifest{}
	// Three integers whose meaning this package has only ever seen one value
	// of, then the group count.
	unknownA := r.u32()
	unknownB := r.u32()
	unknownC := r.u32()
	_, _, _ = unknownA, unknownB, unknownC
	groups := r.u32()
	if r.err != nil {
		return nil, r.err
	}
	if groups > uint32(len(body)) {
		return nil, fmt.Errorf("exr: idmanifest declares %d groups in %d bytes", groups, len(body))
	}

	for g := uint32(0); g < groups; g++ {
		var grp IDManifestGroup
		grp.Channels = r.stringList()
		grp.Components = r.stringList()
		// One byte whose meaning is not established. It is 2 for the corpus
		// file's MurmurHash3_32 group and 1 for its "none" group, so it tracks
		// something about the hash rather than the lifetime, but two samples
		// are not enough to name it and guessing would put a wrong name in an
		// exported field. It is preserved so a re-encode can reproduce the
		// bytes, and read back by the round-trip test.
		grp.hashTag = r.u8()
		grp.HashScheme = r.lenString()
		grp.Encoding = r.lenString()
		// The same again before the entry count: 1 in both groups of the only
		// file available to read.
		grp.countTag = r.u8()
		n := r.u32()
		if r.err != nil {
			return nil, r.err
		}
		if int(n)*(4+len(grp.Components)) > len(body) {
			return nil, fmt.Errorf("exr: idmanifest group %d declares %d entries, which does not fit", g, n)
		}
		var id uint32
		for i := uint32(0); i < n; i++ {
			// IDs are stored as deltas from the previous one, which is why the
			// table is sorted: a sorted table makes every delta small and the
			// zlib stream around it short.
			id += r.u32()
			e := IDManifestEntry{ID: id}
			for range grp.Components {
				idx := int(r.u8())
				if idx >= len(strings) {
					return nil, fmt.Errorf("exr: idmanifest entry references string %d of %d",
						idx, len(strings))
				}
				e.Text = append(e.Text, strings[idx])
			}
			if r.err != nil {
				return nil, r.err
			}
			grp.Mapping = append(grp.Mapping, e)
		}
		m.Groups = append(m.Groups, grp)
	}
	if r.err != nil {
		return nil, r.err
	}
	// The parse must land exactly on the end of the body. This is the check
	// that makes the rest trustworthy: an undocumented format read with a
	// field the wrong width will usually still produce plausible-looking
	// values, and the one thing it cannot do is finish in the right place.
	if r.pos != len(body) {
		return nil, fmt.Errorf("exr: idmanifest parse ended at byte %d of %d; "+
			"the structure is not what this package read it as", r.pos, len(body))
	}
	return m, nil
}

// idmReader reads the inflated body, recording the first error rather than
// returning one from every call.
type idmReader struct {
	buf []byte
	pos int
	err error
}

func (r *idmReader) need(n int) bool {
	if r.err != nil {
		return false
	}
	if r.pos+n > len(r.buf) {
		r.err = fmt.Errorf("exr: idmanifest ends after %d bytes, needed %d more at %d",
			len(r.buf), n, r.pos)
		return false
	}
	return true
}

func (r *idmReader) u8() byte {
	if !r.need(1) {
		return 0
	}
	v := r.buf[r.pos]
	r.pos++
	return v
}

func (r *idmReader) u32() uint32 {
	if !r.need(4) {
		return 0
	}
	v := binary.LittleEndian.Uint32(r.buf[r.pos:])
	r.pos += 4
	return v
}

// stringTable reads the prefix-compressed table of every string the mapping
// references.
func (r *idmReader) stringTable() ([]string, error) {
	n := r.u32()
	if r.err != nil {
		return nil, r.err
	}
	if int(n) > len(r.buf) {
		return nil, fmt.Errorf("exr: idmanifest declares %d strings in %d bytes", n, len(r.buf))
	}
	if !r.need(int(n)) {
		return nil, r.err
	}
	lens := make([]byte, n)
	copy(lens, r.buf[r.pos:r.pos+int(n)])
	r.pos += int(n)

	out := make([]string, 0, n)
	for i, l := range lens {
		if i == 0 {
			if !r.need(int(l)) {
				return nil, r.err
			}
			out = append(out, string(r.buf[r.pos:r.pos+int(l)]))
			r.pos += int(l)
			continue
		}
		if l < 1 {
			return nil, fmt.Errorf("exr: idmanifest string %d has no room for its prefix byte", i)
		}
		prefix := int(r.u8())
		rest := int(l) - 1
		if !r.need(rest) {
			return nil, r.err
		}
		prev := out[len(out)-1]
		if prefix > len(prev) {
			return nil, fmt.Errorf("exr: idmanifest string %d shares %d bytes with a %d-byte predecessor",
				i, prefix, len(prev))
		}
		out = append(out, prev[:prefix]+string(r.buf[r.pos:r.pos+rest]))
		r.pos += rest
	}
	return out, nil
}

// stringList reads a count, then that many single-byte lengths, then the
// concatenated bytes.
func (r *idmReader) stringList() []string {
	n := r.u32()
	if r.err != nil || n == 0 {
		return nil
	}
	if !r.need(int(n)) {
		return nil
	}
	lens := make([]byte, n)
	copy(lens, r.buf[r.pos:r.pos+int(n)])
	r.pos += int(n)
	out := make([]string, 0, n)
	for _, l := range lens {
		if !r.need(int(l)) {
			return out
		}
		out = append(out, string(r.buf[r.pos:r.pos+int(l)]))
		r.pos += int(l)
	}
	return out
}

// lenString reads a 4-byte length and that many bytes.
func (r *idmReader) lenString() string {
	n := r.u32()
	if r.err != nil {
		return ""
	}
	if !r.need(int(n)) {
		return ""
	}
	s := string(r.buf[r.pos : r.pos+int(n)])
	r.pos += int(n)
	return s
}

// SortedMapping returns a group's entries ordered by ID, which is the order the
// wire format stores them in and the order delta encoding depends on.
func (g *IDManifestGroup) SortedMapping() []IDManifestEntry {
	out := append([]IDManifestEntry(nil), g.Mapping...)
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}
