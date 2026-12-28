package compression

import (
	"bytes"
	"encoding/binary"
	"fmt"
)

// This file refuses HTJ2K chunks whose codestream divides a tile into several
// tile-parts. They are valid, and OpenEXR 3.5 writes its files this way, one
// tile-part per resolution.
//
// It is temporary. go-jpeg2000 before 1.6.0 decodes only the first tile-part
// of each tile and reports success, so the chunk would come back as a blurred
// image of the right size. When go.mod moves to go-jpeg2000 1.6.0 or later,
// remove htj2kCheckPixels, htj2kCheckPackets, htj2kCheckTileParts,
// j2kOnlyEmptyPackets and j2kHasSegment, and do what htj2k_tileparts_test.go
// says with the tests and fixtures. ErrHTJ2KUnsupported and the other marker
// helpers have other users.
//
// Two more things belong to that change, and neither can be done before it.
// go-jpeg2000 1.6.0 returns jpeg2000.ErrUnsupportedFeature, which 1.5 does
// not have, for a valid codestream that uses something it does not implement.
// An error from a decode call here that is one has to be wrapped in
// ErrHTJ2KUnsupported, or the README's sentence that a refused file returns
// that error stops being true. And 1.6.0 changes what is read without any
// change here: a codestream cut short is an error where 1.5 returned part of
// it, and features 1.5 read as wrong samples are refused. The changelog entry
// for the bump has to tell users so.

var errHTJ2KTileParts = fmt.Errorf("%w: it divides a tile into tile-parts, as OpenEXR 3.5 writes it; "+
	"rewrite the file with another compression, such as ZIP, to read it", ErrHTJ2KUnsupported)

const j2kSOTSize = 12 // the SOT marker and its segment

var j2kEOC = []byte{0xFF, 0xD9}

// htj2kCheckPixels returns errHTJ2KTileParts if decoding the codestream to
// samples would lose data that lies outside a tile's first tile-part.
//
// Later tile-parts that hold only empty packets lose nothing when skipped, and
// are let through: that is how OpenEXR 3.5 writes a chunk of constant color, a
// black frame for example, and it decodes exactly.
func htj2kCheckPixels(codestream []byte) error {
	return htj2kCheckTileParts(codestream, true)
}

// htj2kCheckPackets returns errHTJ2KTileParts if any tile is divided. Packet
// indexing starts each tile-part again from the tile's first packet, so it
// gives packets the wrong addresses even where the later ones are empty.
func htj2kCheckPackets(codestream []byte) error {
	return htj2kCheckTileParts(codestream, false)
}

// htj2kCheckTileParts walks the codestream's marker segments to the first SOT,
// then from tile-part to tile-part by Psot. It reads headers only, except that
// allowEmpty has it look at a later tile-part's data up to the first byte that
// is not zero. A header it cannot follow is ErrHTJ2KCorrupted.
func htj2kCheckTileParts(cs []byte, allowEmpty bool) error {
	header, ok := j2kMainHeader(cs)
	if !ok {
		return ErrHTJ2KCorrupted
	}
	pos := 2 + len(header)
	// With PPM or PPT the packet headers are kept in those segments, and the
	// tile-part data is packet bodies, whose zero bytes are not empty packets.
	packedHeaders := j2kHasSegment(header, j2kPPM)

	declared, seen := 0, 0 // tile-parts the TNsot fields promise, and those present
	prevTile, prevPart := -1, 0
	for pos+2 <= len(cs) && binary.BigEndian.Uint16(cs[pos:]) == j2kSOT {
		if len(cs)-pos < j2kSOTSize || binary.BigEndian.Uint16(cs[pos+2:]) != j2kSOTSize-2 {
			return ErrHTJ2KCorrupted
		}
		tile := int(binary.BigEndian.Uint16(cs[pos+4:]))
		psot := binary.BigEndian.Uint32(cs[pos+6:])
		part, count := int(cs[pos+10]), int(cs[pos+11])

		// Psot counts from the SOT marker; zero means the rest of the
		// codestream. One that runs past the end is a truncated tile-part,
		// which stays the decoder's to judge.
		end := len(cs)
		if psot != 0 {
			if psot < j2kSOTSize+2 {
				return ErrHTJ2KCorrupted
			}
			if uint64(psot) < uint64(len(cs)-pos) {
				end = pos + int(psot)
			}
		}

		// TNsot may be zero, "not given", so a division also shows as a
		// TPsot past the first.
		if !allowEmpty && (part > 0 || count > 1) {
			return errHTJ2KTileParts
		}
		sod, hasSOD := j2kFindMarker(cs[:end], pos+j2kSOTSize, j2kSOD)
		if hasSOD && j2kHasSegment(cs[pos+j2kSOTSize:sod], j2kPPT) {
			packedHeaders = true
		}
		if part == 0 {
			declared += count
		} else {
			// The decoder keeps the first tile-part it meets, so only parts
			// that follow it in order can be skipped safely.
			if tile != prevTile || part != prevPart+1 {
				return errHTJ2KTileParts
			}
			if !hasSOD {
				return ErrHTJ2KCorrupted
			}
			if packedHeaders || !j2kOnlyEmptyPackets(cs[sod+2:end]) {
				return errHTJ2KTileParts
			}
		}
		seen++
		prevTile, prevPart = tile, part
		pos = end
	}
	if seen < declared {
		return ErrHTJ2KCorrupted // a tile-part the headers promise is missing
	}
	return nil
}

// j2kOnlyEmptyPackets reports whether tile-part data that carries its own packet
// headers is nothing but empty packets. A packet header's first bit says whether
// the packet holds anything (ISO/IEC 15444-1 B.10.3), so an empty packet is a
// single zero byte. The last tile-part runs into the EOC marker when its Psot is
// zero.
func j2kOnlyEmptyPackets(data []byte) bool {
	for _, b := range bytes.TrimSuffix(data, j2kEOC) {
		if b != 0 {
			return false
		}
	}
	return true
}
