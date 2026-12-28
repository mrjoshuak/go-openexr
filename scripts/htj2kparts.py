#!/usr/bin/env python3
"""Exit 0 if an HTJ2K EXR file divides a tile into tile-parts, 1 if it does not,
and 2 if it cannot tell.

usage: htj2kparts.py FILE.exr

scripts/validate.sh uses this to decide whether a refusal to read an HTJ2K
file the reference wrote is one this library is allowed. go-jpeg2000 before
1.6.0 reads only a tile's first tile-part, so a divided tile is refused; a
HALF or FLOAT file that is not divided has to be read exactly.

It finds SOT marker segments by their bytes (FF90 with Lsot 10) and reads
TPsot and TNsot from each. Packet data cannot hold a marker code above FF8F,
so inside a codestream the bytes are an SOT wherever they turn up. This is a
check for files the reference has just written. It is not a parser.
"""
import re
import struct
import sys


def divided(data):
    for m in re.finditer(rb"\xff\x90\x00\x0a", data):
        fields = data[m.start() + 4 : m.start() + 12]
        if len(fields) < 8:
            continue
        _isot, _psot, tpsot, tnsot = struct.unpack(">HIBB", fields)
        if tpsot > 0 or tnsot > 1:
            return True
    return False


def main():
    if len(sys.argv) != 2:
        print("usage: htj2kparts.py FILE.exr", file=sys.stderr)
        sys.exit(2)
    with open(sys.argv[1], "rb") as f:
        data = f.read()
    if b"\xff\x90\x00\x0a" not in data:
        print(f"{sys.argv[1]}: no tile-part header found; not an HTJ2K file", file=sys.stderr)
        sys.exit(2)
    sys.exit(0 if divided(data) else 1)


if __name__ == "__main__":
    main()
