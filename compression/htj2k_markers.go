package compression

import "encoding/binary"

// JPEG 2000 markers this package looks for before a codestream is decoded
// (ISO/IEC 15444-1 Table A.2 and 15444-2 Table A.2).
const (
	j2kSOC = 0xFF4F
	j2kPPM = 0xFF60
	j2kPPT = 0xFF61
	j2kNLT = 0xFF76
	j2kSOT = 0xFF90
	j2kSOD = 0xFF93
)

// j2kSegment reads the marker segment at pos: its marker, its body after the
// length field, and where the next one starts. SOC and SOD have no segment, so
// a caller tests for them first.
func j2kSegment(cs []byte, pos int) (marker uint16, body []byte, next int, ok bool) {
	if pos+4 > len(cs) || cs[pos] != 0xFF {
		return 0, nil, 0, false
	}
	n := int(binary.BigEndian.Uint16(cs[pos+2:]))
	if n < 2 || n > len(cs)-pos-2 {
		return 0, nil, 0, false
	}
	next = pos + 2 + n
	return binary.BigEndian.Uint16(cs[pos:]), cs[pos+4 : next], next, true
}

// j2kFindMarker steps over whole marker segments from pos until it reaches
// marker, and returns its offset.
func j2kFindMarker(cs []byte, pos int, marker uint16) (int, bool) {
	for pos+2 <= len(cs) {
		if binary.BigEndian.Uint16(cs[pos:]) == marker {
			return pos, true
		}
		_, _, next, ok := j2kSegment(cs, pos)
		if !ok {
			return 0, false
		}
		pos = next
	}
	return 0, false
}

// j2kHasSegment reports whether a run of whole marker segments holds marker.
func j2kHasSegment(segments []byte, marker uint16) bool {
	_, ok := j2kFindMarker(segments, 0, marker)
	return ok
}

// j2kMainHeader returns the main header's marker segments: what lies between
// SOC and the first SOT.
func j2kMainHeader(cs []byte) ([]byte, bool) {
	if len(cs) < 2 || binary.BigEndian.Uint16(cs) != j2kSOC {
		return nil, false
	}
	sot, ok := j2kFindMarker(cs, 2, j2kSOT)
	if !ok {
		return nil, false
	}
	return cs[2:sot], true
}
