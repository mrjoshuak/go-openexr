#!/usr/bin/env python3
"""Write an uncompressed scanline EXR with subsampled channels, byte by byte.

    subsampsrc.py [--size WxH] [--origin X,Y] [--mixed] [--name PART] <out.exr> <xSampling> <ySampling>

scripts/gen-conformance-testdata.sh hands the file to the reference
implementation, which checks it and rewrites it compressed. No reference tool
will create a file with subsampled channels from nothing, and the corpus is no
place for one this library wrote, so the file is put together here from the
file layout itself: the header, the offset table, and one chunk per scanline
that holds a channel's row only where y is a multiple of its ySampling.

The content is the pattern scripts/subsampgen writes for the gate. The channel
sorted i-th holds

    code = 150*i + 5*(x - minX) + (y - minY)

at image pixel (x, y), stored as 1024 + code in a HALF channel and as
25600 + code in a UINT one: the bit pattern 0x6400 + code either way.

Prints the samples on stdout as "<channel> <x> <y> <value>" in each channel's
own coordinates, the form scripts/exrpartdump prints, so that what the
reference reads from the rewritten file can be compared with what was meant.
"""
import struct
import sys

UINT, HALF = 0, 1


def attr(name, kind, value):
    return name.encode() + b"\0" + kind.encode() + b"\0" + struct.pack("<i", len(value)) + value


def main():
    args = sys.argv[1:]
    width, height, min_x, min_y, mixed, part = 60, 42, 6, -12, False, None
    while args and args[0].startswith("--"):
        flag = args.pop(0)
        if flag == "--mixed":
            mixed = True
        elif flag == "--size":
            width, height = (int(v) for v in args.pop(0).split("x"))
        elif flag == "--origin":
            min_x, min_y = (int(v) for v in args.pop(0).split(","))
        elif flag == "--name":
            part = args.pop(0)
        else:
            args = []
    if len(args) != 3:
        print(__doc__.split("\n")[2].strip(), file=sys.stderr)
        return 2
    path, xs, ys = args[0], int(args[1]), int(args[2])
    if min_x % xs or width % xs or min_y % ys or height % ys:
        print("a %dx%d window at (%d,%d) is not a whole number of %dx%d samples; "
              "the reference refuses such a file" % (width, height, min_x, min_y, xs, ys), file=sys.stderr)
        return 1

    # (name, type, xSampling, ySampling), in the order the file keeps them.
    channels = [("Y", HALF, 1, 1), ("BY", HALF, xs, ys), ("RY", HALF, xs, ys)]
    if mixed:
        channels += [("ID", UINT, 1, 1), ("ZS", UINT, xs, ys)]
    channels.sort()

    def sample(ci, x, y):
        code = 150 * ci + 5 * (x - min_x) + (y - min_y)
        if channels[ci][1] == HALF and code > 1023:
            raise ValueError("the pattern does not fit a HALF at this size")
        return code

    chlist = b""
    for name, kind, cxs, cys in channels:
        chlist += name.encode() + b"\0" + struct.pack("<iB3xii", kind, 0, cxs, cys)
    chlist += b"\0"
    window = struct.pack("<4i", min_x, min_y, min_x + width - 1, min_y + height - 1)
    header = (attr("channels", "chlist", chlist)
              + attr("compression", "compression", b"\0")
              + attr("dataWindow", "box2i", window)
              + attr("displayWindow", "box2i", struct.pack("<4i", 0, 0, width - 1, height - 1))
              + attr("lineOrder", "lineOrder", b"\0")
              + attr("pixelAspectRatio", "float", struct.pack("<f", 1.0))
              + attr("screenWindowCenter", "v2f", struct.pack("<2f", 0.0, 0.0))
              + attr("screenWindowWidth", "float", struct.pack("<f", 1.0)))
    if part is not None:
        header += attr("name", "string", part.encode()) + attr("type", "string", b"scanlineimage")
    header += b"\0"

    chunks = []
    for y in range(min_y, min_y + height):
        row = b""
        for ci, (name, kind, cxs, cys) in enumerate(channels):
            if y % cys:
                continue
            for x in range(min_x, min_x + width, cxs):
                if kind == HALF:
                    row += struct.pack("<H", 0x6400 + sample(ci, x, y))
                else:
                    row += struct.pack("<I", 25600 + sample(ci, x, y))
        chunks.append(struct.pack("<ii", y, len(row)) + row)

    start = 8 + len(header) + 8 * len(chunks)
    table = b""
    for chunk in chunks:
        table += struct.pack("<Q", start)
        start += len(chunk)
    with open(path, "wb") as fh:
        fh.write(struct.pack("<II", 20000630, 2) + header + table + b"".join(chunks))

    for ci, (name, kind, cxs, cys) in enumerate(channels):
        base = 1024 if kind == HALF else 25600
        for y in range(min_y, min_y + height, cys):
            for x in range(min_x, min_x + width, cxs):
                print("%s %d %d %d" % (name, (x - min_x) // cxs, (y - min_y) // cys, base + sample(ci, x, y)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
