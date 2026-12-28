#!/usr/bin/env python3
"""Say whether every chunk of a compressed scanline EXR was really compressed.

    chunkpacked.py [--min-chunks N] <uncompressed.exr> <coded.exr>

A writer stores a chunk as it is when compressing it would not make it smaller,
and a reader knows only by the chunk's size. A file can therefore name a
compression in its header and hold no chunk that compression ever touched,
which is how a check of PIZ with subsampled channels passed for a file whose
one chunk was stored raw.

The two files are the same image, the first uncompressed. Each scanline of
that one is a chunk of its own, so the size of a coded chunk's samples is the
sum of the uncompressed file's chunks for the rows it covers. Nothing here
works a chunk's size out from the channel list, and nothing is shared with the
library: the header and the offset tables are read as the file layout
describes them.

Prints one line per part and exits 0 when every chunk of every part is smaller
than its samples. Exits 1, naming the chunks, when one is not, when a part has
fewer chunks than --min-chunks, or when the two files are not the same image.
Scanline parts only.
"""
import struct
import sys

# Scanlines in a chunk, by the value of the compression attribute.
LINES = {0: 1, 1: 1, 2: 1, 3: 16, 4: 32, 5: 16, 6: 32, 7: 32, 8: 32, 9: 256}


def cstring(data, pos):
    end = data.index(b"\0", pos)
    return data[pos:end].decode("latin-1"), end + 1


def read_parts(path):
    """Return, for each part, its window, lines per chunk and {y: packed size}."""
    with open(path, "rb") as fh:
        data = fh.read()
    magic, version = struct.unpack_from("<II", data, 0)
    if magic != 20000630:
        raise ValueError("%s is not an OpenEXR file" % path)
    multipart = bool(version & 0x1000)
    if version & 0x800:
        raise ValueError("%s holds deep data" % path)

    pos = 8
    headers = []
    while True:
        attrs = {}
        while data[pos] != 0:
            name, pos = cstring(data, pos)
            _, pos = cstring(data, pos)
            (size,) = struct.unpack_from("<i", data, pos)
            attrs[name] = data[pos + 4:pos + 4 + size]
            pos += 4 + size
        pos += 1
        if multipart and not attrs:
            break
        headers.append(attrs)
        if not multipart:
            break

    parts = []
    for attrs in headers:
        if "tiles" in attrs:
            raise ValueError("%s has a tiled part" % path)
        min_x, min_y, max_x, max_y = struct.unpack("<4i", attrs["dataWindow"])
        lines = LINES[attrs["compression"][0]]
        count = (max_y - min_y + lines) // lines
        offsets = struct.unpack_from("<%dQ" % count, data, pos)
        pos += 8 * count
        chunks = {}
        for off in offsets:
            if multipart:
                off += 4
            y, packed = struct.unpack_from("<ii", data, off)
            chunks[y] = packed
        parts.append({"min_y": min_y, "max_y": max_y, "lines": lines, "chunks": chunks})
    return parts


def main():
    args = sys.argv[1:]
    min_chunks = 1
    if len(args) >= 2 and args[0] == "--min-chunks":
        min_chunks = int(args[1])
        args = args[2:]
    if len(args) != 2:
        print("usage: chunkpacked.py [--min-chunks N] <uncompressed.exr> <coded.exr>", file=sys.stderr)
        return 2
    plain, coded = read_parts(args[0]), read_parts(args[1])
    if len(plain) != len(coded):
        print("%d parts and %d: not the same image" % (len(plain), len(coded)))
        return 1

    status = 0
    for n, (p, c) in enumerate(zip(plain, coded)):
        if p["lines"] != 1 or (p["min_y"], p["max_y"]) != (c["min_y"], c["max_y"]):
            print("part %d: the first file is not the second one uncompressed" % n)
            return 1
        raw_stored = []
        for y in sorted(c["chunks"]):
            last = min(y + c["lines"] - 1, c["max_y"])
            raw = sum(p["chunks"][row] for row in range(y, last + 1))
            if c["chunks"][y] >= raw:
                raw_stored.append("rows %d to %d (%d bytes, %d as samples)" % (y, last, c["chunks"][y], raw))
        total = len(c["chunks"])
        if raw_stored:
            print("part %d: %d of %d chunks are stored raw: %s" % (n, len(raw_stored), total, "; ".join(raw_stored)))
            status = 1
        elif total < min_chunks:
            print("part %d: %d chunks, and %d are wanted" % (n, total, min_chunks))
            status = 1
        else:
            print("part %d: all %d chunks are smaller than their samples" % (n, total))
    return status


if __name__ == "__main__":
    sys.exit(main())
