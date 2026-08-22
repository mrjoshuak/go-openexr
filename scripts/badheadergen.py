#!/usr/bin/env python3
"""Write a minimal EXR whose header violates one of the reference's bounds.

    badheadergen.py <out.exr> <violation>

Violations: par_zero, par_negative, par_nan, par_inf, display_empty,
screenww_negative — plus "none" for a control file and "screenww_zero"
for a value the reference accepts.

It exists because this library refuses to write these headers now, which is the
point of the fix — but the gate still has to prove the boundary is the
reference's rather than one this library invented. So the violating file is
built by hand, byte by byte, and handed to libOpenEXR: the reference refusing
it is what makes the Go-side refusal a conformance fact instead of an opinion.
Every file here is a well-formed uncompressed single-channel EXR apart from the
one violated field. The channel is FLOAT so the 16-byte rows match it.
"""
import struct
import sys

VIOLATIONS = {
    "none": {},
    "par_zero": {"par": struct.pack("<f", 0.0)},
    "par_negative": {"par": struct.pack("<f", -1.0)},
    "par_nan": {"par": struct.pack("<I", 0x7FC00000)},
    "par_inf": {"par": struct.pack("<I", 0x7F800000)},
    "display_empty": {"display": struct.pack("<iiii", 5, 5, 2, 2)},
    "screenww_negative": {"sww": struct.pack("<f", -1.0)},
    # Not a violation: the reference ACCEPTS a zero screenWindowWidth, and the
    # gate uses this to pin the accept side of the boundary as well as the
    # refuse side. Refusing more than the reference is its own divergence.
    "screenww_zero": {"sww": struct.pack("<f", 0.0)},
}


def attr(name, typ, payload):
    return (name.encode() + b"\0" + typ.encode() + b"\0" +
            struct.pack("<i", len(payload)) + payload)


def main():
    if len(sys.argv) != 3 or sys.argv[2] not in VIOLATIONS:
        print("usage: badheadergen.py <out.exr> <%s>" % "|".join(sorted(VIOLATIONS)),
              file=sys.stderr)
        return 2
    v = VIOLATIONS[sys.argv[2]]

    hdr = b"\x76\x2f\x31\x01" + struct.pack("<I", 2)
    hdr += attr("channels", "chlist", b"Y\0" + struct.pack("<iiii", 2, 0, 1, 1) + b"\0")
    hdr += attr("compression", "compression", bytes([0]))
    hdr += attr("dataWindow", "box2i", struct.pack("<iiii", 0, 0, 3, 3))
    hdr += attr("displayWindow", "box2i",
                v.get("display", struct.pack("<iiii", 0, 0, 3, 3)))
    hdr += attr("lineOrder", "lineOrder", bytes([0]))
    hdr += attr("pixelAspectRatio", "float", v.get("par", struct.pack("<f", 1.0)))
    hdr += attr("screenWindowCenter", "v2f", struct.pack("<ff", 0, 0))
    hdr += attr("screenWindowWidth", "float", v.get("sww", struct.pack("<f", 1.0)))
    hdr += b"\0"

    off = len(hdr) + 4 * 8
    body = b""
    table = b""
    for y in range(4):
        table += struct.pack("<q", off + len(body))
        body += struct.pack("<i", y) + struct.pack("<i", 16)
        body += struct.pack("<ffff", 0.5, 0.5, 0.5, 0.5)

    with open(sys.argv[1], "wb") as fh:
        fh.write(hdr + table + body)
    return 0


sys.exit(main())
