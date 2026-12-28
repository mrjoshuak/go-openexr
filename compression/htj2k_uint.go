package compression

import (
	"encoding/binary"
	"fmt"
)

const (
	nltAllComponents    = 0xFFFF // Cnlt: every component without a segment of its own
	nltBinaryComplement = 3      // Tnlt: the transform that carries raw bit patterns
)

// htj2kCheckUint refuses a chunk with a UINT channel stored as plain unsigned
// integers, which is how OpenEXR stores every UINT channel.
//
// go-jpeg2000 has no way to hand back 32-bit integers. It returns such a
// component as float32 numbers, while a component under the binary complement
// transform comes back as float32 bit patterns, and only the second can be
// turned into the channel's samples. Without this check 429497 read as
// 1221703456, the bits of the float 429497, and larger values lost their low
// bits as well. This package writes UINT channels under the transform, so its
// own files are not refused.
//
// channels are in EXR order and channelMap gives each component's channel.
func htj2kCheckUint(cs []byte, channels []HTJ2KChannelInfo, channelMap []uint16) error {
	hasUint := false
	for _, ch := range channels {
		hasUint = hasUint || ch.Type == HTJ2KPixelTypeUint
	}
	if !hasUint {
		return nil
	}

	header, ok := j2kMainHeader(cs)
	if !ok {
		return ErrHTJ2KCorrupted
	}
	// A component's own segment overrides the one for all components, wherever
	// each stands. OpenJPH states the rule at param_nlt in ojph_params.h.
	fallback, own := byte(0), map[uint16]byte{}
	for pos := 0; pos < len(header); {
		marker, body, next, ok := j2kSegment(header, pos)
		if !ok {
			return ErrHTJ2KCorrupted
		}
		pos = next
		if marker != j2kNLT {
			continue
		}
		if len(body) < 4 { // Cnlt, BDnlt, Tnlt
			return ErrHTJ2KCorrupted
		}
		if c := binary.BigEndian.Uint16(body); c == nltAllComponents {
			fallback = body[3]
		} else {
			own[c] = body[3]
		}
	}

	for comp, c := range channelMap {
		if int(c) >= len(channels) {
			return ErrHTJ2KChannelMap
		}
		if channels[c].Type != HTJ2KPixelTypeUint {
			continue
		}
		transform, ok := own[uint16(comp)]
		if !ok {
			transform = fallback
		}
		if transform != nltBinaryComplement {
			return fmt.Errorf("%w: unsigned integer channel %q is stored as plain integers, as OpenEXR writes it; "+
				"rewrite the file with another compression, such as ZIP, to read it",
				ErrHTJ2KUnsupported, channels[c].Name)
		}
	}
	return nil
}
