#!/usr/bin/env python3
"""Compare the preview attributes of two EXR files byte for byte.

    prevcmp.py <a.exr> <b.exr>

Prints "exact" and exits 0 when the previews are identical, or a description
of the difference and exits 1.

It walks the header rather than searching for the attribute name, because a
preview's pixels are arbitrary bytes and can contain any pattern a search
would look for, including the word "preview" itself.
"""
import struct
import sys


def preview(path):
    d = open(path, "rb").read()
    pos = 8  # magic and version

    def rs():
        nonlocal pos
        s = pos
        while d[pos] != 0:
            pos += 1
        o = d[s:pos].decode("utf-8", "replace")
        pos += 1
        return o

    while True:
        name = rs()
        if name == "":
            return None
        rs()  # type
        size = struct.unpack("<i", d[pos:pos + 4])[0]
        pos += 4
        if name == "preview":
            w, h = struct.unpack("<II", d[pos:pos + 8])
            return w, h, d[pos + 8:pos + size]
        pos += size


def main():
    if len(sys.argv) != 3:
        print("usage: prevcmp.py <a.exr> <b.exr>")
        return 1
    a = preview(sys.argv[1])
    b = preview(sys.argv[2])
    if a is None or b is None:
        which = sys.argv[1] if a is None else sys.argv[2]
        print(f"{which} has no preview attribute")
        return 1
    if a[:2] != b[:2]:
        print(f"preview is {a[0]}x{a[1]}, the reference makes {b[0]}x{b[1]}")
        return 1
    n = sum(1 for x, y in zip(a[2], b[2]) if x != y)
    if n:
        worst = max(abs(x - y) for x, y in zip(a[2], b[2]))
        print(f"{n}/{len(b[2])} preview bytes differ, worst by {worst}")
        return 1
    print("exact")
    return 0


sys.exit(main())
