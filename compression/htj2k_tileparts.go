package compression

import (
	"bytes"
	"encoding/binary"
	"errors"
)

// ErrHTJ2KTileParts reports an HTJ2K chunk whose codestream divides a tile
// into several tile-parts. The chunk is valid, and OpenEXR 3.5 writes its
// files this way, one tile-part per resolution. It is not corruption: another
// reader will decode the file.
//
// This error is temporary. go-jpeg2000 before 1.6.0 decodes only the first
// tile-part of each tile and reports success, so the chunk would come back as
// a blurred image of the right size. When go.mod moves to go-jpeg2000 1.6.0 or
// later, the check that returns this error is to be removed, and nothing will
// return it.
var ErrHTJ2KTileParts = errors.New("compression: this HTJ2K data is valid but divides a tile into " +
	"tile-parts, as OpenEXR 3.5 writes it, and this version of go-openexr cannot decode that yet; " +
	"rewrite the file with another compression, such as ZIP, to read it")

// JPEG 2000 markers the tile-part walk needs (ISO/IEC 15444-1 Table A.2).
const (
	j2kSOC = 0xFF4F
	j2kSOT = 0xFF90
	j2kSOD = 0xFF93

	j2kSOTSize = 12 // the SOT marker and its segment
)

var j2kEOC = []byte{0xFF, 0xD9}

// htj2kCheckPixels returns ErrHTJ2KTileParts if decoding the codestream to
// samples would lose data that lies outside a tile's first tile-part.
//
// Later tile-parts that hold only empty packets lose nothing when skipped, and
// are let through: that is how OpenEXR 3.5 writes a chunk of constant color, a
// black frame for example, and it decodes exactly.
//
// Remove this, and its callers' use of it, with go-jpeg2000 1.6.0: see
// ErrHTJ2KTileParts.
func htj2kCheckPixels(codestream []byte) error {
	return htj2kCheckTileParts(codestream, true)
}

// htj2kCheckPackets returns ErrHTJ2KTileParts if any tile is divided. Packet
// indexing starts each tile-part again from the tile's first packet, so it
// gives packets the wrong addresses even where the later ones are empty.
//
// Remove this together with htj2kCheckPixels.
func htj2kCheckPackets(codestream []byte) error {
	return htj2kCheckTileParts(codestream, false)
}

// htj2kCheckTileParts walks the codestream's marker segments to the first SOT,
// then from tile-part to tile-part by Psot. It reads headers only, except that
// allowEmpty has it look at a later tile-part's data up to the first byte that
// is not zero. A header it cannot follow is ErrHTJ2KCorrupted.
func htj2kCheckTileParts(cs []byte, allowEmpty bool) error {
	if len(cs) < 2 || binary.BigEndian.Uint16(cs) != j2kSOC {
		return ErrHTJ2KCorrupted
	}
	pos, ok := j2kFindMarker(cs, 2, j2kSOT)
	if !ok {
		return ErrHTJ2KCorrupted
	}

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
			return ErrHTJ2KTileParts
		}
		if part == 0 {
			declared += count
		} else {
			// The decoder keeps the first tile-part it meets, so only parts
			// that follow it in order can be skipped safely.
			if tile != prevTile || part != prevPart+1 {
				return ErrHTJ2KTileParts
			}
			sod, ok := j2kFindMarker(cs[:end], pos+j2kSOTSize, j2kSOD)
			if !ok {
				return ErrHTJ2KCorrupted
			}
			if !j2kOnlyEmptyPackets(cs[sod+2 : end]) {
				return ErrHTJ2KTileParts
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

// j2kFindMarker steps over whole marker segments from pos until it reaches
// marker, and returns its offset.
func j2kFindMarker(cs []byte, pos int, marker uint16) (int, bool) {
	for pos+2 <= len(cs) {
		m := binary.BigEndian.Uint16(cs[pos:])
		if m == marker {
			return pos, true
		}
		if m>>8 != 0xFF || pos+4 > len(cs) {
			return 0, false
		}
		n := int(binary.BigEndian.Uint16(cs[pos+2:]))
		if n < 2 {
			return 0, false
		}
		pos += 2 + n
	}
	return 0, false
}

// j2kOnlyEmptyPackets reports whether tile-part data is nothing but empty
// packets. A packet header's first bit says whether the packet holds anything
// (ISO/IEC 15444-1 B.10.3), so an empty packet is a single zero byte. The last
// tile-part runs into the EOC marker when its Psot is zero.
func j2kOnlyEmptyPackets(data []byte) bool {
	for _, b := range bytes.TrimSuffix(data, j2kEOC) {
		if b != 0 {
			return false
		}
	}
	return true
}
