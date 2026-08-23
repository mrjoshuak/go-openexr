# Roadmap

The goal is complete OpenEXR support in pure Go, with every codec demonstrated
against the reference implementation rather than against ourselves.

## How anything gets marked done here

Issue #4 was reported as "float32 scanline reads return zeros". Chasing it found
that ZIP, ZIPS, RLE and PIZ were all non-interoperable in both directions, and
that the test suite could not see it because every codec test was symmetric: a
round trip, or one in-repo implementation against another, or a fixture this
library generated. A defect applied identically to the encoder and the decoder
is invisible to all three.

An audit then found 125 candidate false-assurance tests, 21 of them *proven*
unable to fail by mutation testing.

So an item below is done when:

1. The reference implementation reads what we write — bit-identical for a
   lossless codec, within a bound derived from the format for a lossy one.
2. We read reference-written files to the same standard.
3. Both run in `scripts/validate.sh`.
4. Any new test is shown to be able to fail, by mutating its subject and
   watching it die. `scripts/mutation/run.py` automates this.

Assertions anchor to the specification or to a reference-written fixture, never
to our own output.

## Why this order

Most of what follows is conformance hygiene. One item is not, and it sits first
because it is the only thing here that a wrapping format cannot do for you.

OpenEXR handles multi-resolution entirely at the file level: mipmap and ripmap
levels in tiled files, with the compressor treated as an opaque per-chunk unit
that decompresses whole or not at all. The compressor interface takes no
resolution or quality parameter — `dwaCompressionLevel` is the sole exception in
the format.

But an HTJ2K chunk is a JPEG 2000 codestream, and that codestream keeps every
capability the standard gives it: resolution levels, precinct-addressable
packets, quality layers. `HTJ2KBuildPacketIndex()` already locates packets as
byte ranges without copying. So a reader that knows the trick can pull a
viewport, at a chosen resolution, from an ordinary conforming HTJ2K EXR — no
mipmaps required, no proxy pyramid, and for a file in object storage, an HTTP
range request rather than a decode service.

This is an extension, not a fork. The files stay byte-identical to what any
other implementation writes and reads; other readers simply decompress the whole
chunk, exactly as the format specifies. Mipmapped input stays supported for
files written by tools that do not know the trick — but that path gives levels
only, not regions and not progressive quality, so it is a genuine fallback
rather than an equivalent.

Both halves of this lived in go-jpeg2000 and were unfinished there. Precinct
partitions are read correctly as of its v1.5.2 and region decode landed in
v1.5.3, so the capability is real now rather than planned: `File.ReadRegion`
turns a rectangle into chunks, fetches those chunks alone, and decodes only the
code-blocks the rectangle can reach.

## Now

Nothing open. Every item that stood here is struck through below, with what it
measured. The work that remains is under Later.

### ~~A viewport of a mipmap level, in one call~~ — done, and it is the answer for HD from 5K

`File.ReadRegionLevel` reads a rectangle of a chosen resolution level.
`ReadRegion` is it at level (0, 0) and is unchanged.

Everything underneath already took a level — `ChunksForRegion` has the
parameter, `TiledReader.ReadTileLevel` is gated at every level of mipmaps and
ripmaps — and the one-call viewport API was hardcoded to zero. That gap mattered
more than its size, because the pyramid is the mechanism for showing a 5K plate
at HD and the codestream's own resolution levels are not: a mipmap level is
computed by a real downsample filter at write time, while a reduced-resolution
decode of a float chunk averages reinterpreted bit patterns and is unusable for
display wherever the image spans exponents or touches zero.

Gated against libOpenEXR on the mipmapped HTJ2K fixture the tiled section
already writes, at three levels, with a mutation that resolves every request at
level 0 — the per-level fixture content differs by a constant, so a substituted
level is unmistakable rather than merely blurry.

### ~~A precinct partition, as an opt-in~~ — done, with the deviation named

`HTJ2KEncodeOptions.PrecinctSizeLog2`, reachable from either writer through
`SetHTJ2KEncodeOptions`. The default is untouched and stays what libOpenEXR
would have written; asking for a partition is the one thing this library will
write that the reference encoder would not.

Three things had to hold and each is gated separately. **The default is
unchanged** — pinned not only by comparing the optioned and un-optioned paths
against each other, which a mutation showed is not enough (a change to what
"default" means moves both together), but against Scod bit 0 of the COD marker,
the codestream's own statement about whether it carries a partition. **The
reference still reads it**: libOpenEXR 3.4.14 reads a precinct-partitioned file
to the same 262144 samples as the plain one, exactly. That was the open question
and it is now a measurement. **And it buys something**: on a 512x512 chunk, a
128x128 region decodes 66794 code-block bytes instead of 151960, for 2.51% more
file.

What it is for is addressability inside a chunk. Without a partition a
resolution is one packet covering everything, so the packet index can only ever
return all of it however small the region — 18 of 18 packets, 100% of the bytes.
That is the ceiling this lifts, and it is why the option exists rather than the
partition simply being switched on: the trade is the caller's to make, not this
library's to make silently.

### ~~Viewport reads of a scanline part~~ — done, and it is where HTJ2K saves most

`File.ReadRegion` serves a scanline part. It refused them outright before, which
mattered more than it sounds: scanline is the format's default storage and most
EXRs in the world use it, so the viewport path applied to the minority of files.

The geometry differs from a tiled part in both directions, and the numbers say
so. A scanline chunk is the full width of the data window by 32 or 256 rows, so
a viewport pulls whole rows and the chunk-level saving is weaker — a 128x128
rectangle of a reference-written 512x512 file reads 9 of 32 chunks and 299886 of
1066785 bytes. But for HTJ2K the viewport is a small part of a very wide chunk,
which is where the codestream saving is largest: a 256x256 viewport of a
2048x512 scanline part decodes 31254 of 57096 code-block bytes, against a 256x256
tile where the chunk is already viewport-sized and nothing can be skipped at all.

Gated against libOpenEXR on a file oiiotool wrote, so nothing this library
produced is involved, with a mutation that takes the region's columns as
absolute rather than window-relative — invisible at a window of (0, 0), which is
what every scanline fixture here used before.

### ~~Reduced-resolution decode of an HTJ2K chunk~~ — done, and the refusal was a measurement error

`HTJ2KDecodeOptions.ReduceResolution` works. A chunk decodes at half, quarter or
eighth resolution, and costs proportionally less: on a 256x256 float chunk,
reduce 1 puts 66% of the code-block bytes through the block coder, reduce 2 34%,
reduce 3 15%. Gated against `ojph_expand -skip_res` on the chunk's own
codestream at four levels, bit-identical at every one.

It was refused, and the refusal is worth recording because it cost a working
capability. The measurement behind it — "samples off by 175 on a ramp spanning
0 to 2" — compared a reduced decode against a downsample of the full decode.
That is not what a reduced decode produces: the LL band at resolution r is the
image the wavelet reconstructs at that scale, not an arithmetic average of the
finer one, so the two disagree by construction. Against the reference's own
reduced decode, this library was already exact. The oracle was wrong, not the
code.

**What a reduced decode is not.** It is not a proxy image, and this is a
property of the format rather than of this implementation. An EXR HTJ2K chunk
carries float samples as reinterpreted bit patterns under an NLT point
transform, so the wavelet runs over bit patterns and the reduced LL is a
log-domain average of them. Measured on a ramp over [0, 2): one level of
reduction produces values from 2.2e-23 to 17.75 — and `ojph_expand` produces the
same values, bit for bit. Anything wanting a viewable half-resolution frame has
to downsample the samples, not the codestream. What a reduced decode is good for
is cost: fewer bytes through the block coder for a correctly reconstructed
lower-resolution signal.

Fixing this also closed a silent defect one layer down. A reduced decode of
binary32 content using the extremes of the NLT word produces a coefficient with
no float bit pattern to map back to, and go-jpeg2000 narrowed it with a plain
int32 conversion and returned the wrapped value — 9 of 256 samples wrong against
OpenJPH, each by exactly the sign-magnitude complement, with nothing reported.
It returns an error naming the sample now, as of v1.5.6.

### ~~Codestream-level decode through the EXR API~~ — done, and measured

`File.ReadRegion` reads a rectangle of a tiled part without reading or
decompressing the rest of the file. `ChunksForRegion` resolves the rectangle to
the tiles that hold it from chunk headers alone; those chunks are fetched by
byte range; and for HTJ2K the chunk's own codestream is decoded for the
rectangle, so the block coder never runs on the code-blocks the rectangle cannot
reach. `HTJ2KDecompressPartial` remains the layer below, and now reports what it
decoded and what a region let it skip.

Measured by the gate on a 512x512 HTJ2K file in 256x256 tiles, data window at
(13, -7), for a 128x128 rectangle straddling two tiles: 2 of 4 chunks, 13856 of
25905 file bytes, and inside those chunks 11114 code-block bytes decoded against
2017 skipped. Every sample matches what libOpenEXR reads for the same rectangle.

Two things are worth stating plainly rather than leaving to be inferred.

**The codestream saving is real but modest, and the format is why.** An EXR
HTJ2K chunk must be the chunk the reference implementation would have written —
128x32 code-blocks, five decompositions, no precinct partition
(`internal_ht.cpp`). With no precincts, addressing is per code-block, and a
code-block's influence is its band rectangle grown by the synthesis margin,
about 64 samples at the lowest resolution. Below roughly a 256x256 tile, every
code-block reaches every pixel and nothing can be skipped at all; the saving is
then entirely at the chunk level, which is still most of it. Precincts would
sharpen this considerably, and writing them would make the file something the
reference did not write. That trade is not this library's to make silently.

**Only HTJ2K has an interior to address.** A ZIP or PIZ chunk decompresses whole
or not at all, so for those `ReadRegion` saves the chunk reads and nothing more,
and reports a skipped count of zero rather than implying otherwise. The gate
asserts that zero on a ZIP file `exrmaketiled` wrote, because reporting a saving
that does not exist is the easiest way for this API to overstate itself.

Reduced-resolution decode is still refused, and its tests assert the refusal. An
EXR HTJ2K chunk always carries an NLT point transform, and a reduced decode
stops the inverse wavelet at an LL subband, leaving values NLT maps back from
rather than samples — measured at off by 175 on a ramp spanning 0 to 2. It is
listed under Later.

### ~~Expose the chunk offset table for indexed reads~~ — done, and it composes

`File.ChunkRange` gives a chunk's offset and length by reading its header
alone, `File.ChunkRanges` gives the whole table, and `ChunksForScanlines` and
`ChunksForRegion` turn a row range or a viewport at a chosen level into the
chunks that hold it. Nothing is decompressed.

The two indexes compose, which is the point: for a 128x128 image in 32x32 tiles
under HTJ2K, a 32x32 viewport resolves to 1 of 16 chunks and 674 of 6611 bytes,
and that chunk's codestream then yields 6 packets each with its own byte range,
through go-jpeg2000's packet index. A viewport becomes a set of byte ranges
before any pixel data is read.

Closing this also closed a hole it ran straight into: **HTJ2K was not
implemented for tiles at all**. Both identifiers were missing from the tiled
compression switch, so a tiled header declaring `htj2k256` or `htj2k32`
produced "compression not yet implemented" from the writer — the one
compression a tiled cloud workflow most wants. It is implemented on both sides
now and gated, half, float and mipmapped, with libOpenEXR reading every level
back.

### ~~Correct the tests that still deny HTJ2K works~~ — done

`TestHTJ2K_NotSupported` logged "Not supported (intentional limitation)" and
asserted nothing, and `TestCompliance_Summary` listed HTJ2K as "[ ] Not
Supported (requires CGO)". Both HTJ2K compressions are implemented, verified
bit-identical against the reference for half, float and uint at both block
sizes, and now over tiles as well — so those tests were not merely vacuous,
they told a reader the opposite of the truth.

`TestHTJ2KIsSupported` replaces them and dies under a mutation that swaps the
two chunk sizes.

### ~~`ScanlineWriter` truncates silently~~ — done

The chunk offset table can only be filled in once the offsets are known, so it
was written by `Close` alone. A caller who never called `Close` left a file
whose table was all zeros — and this library's own reader recovered by scanning
while the reference, which locates every chunk through the table, did not. The
file looked fine here and was unreadable everywhere else, which is why the
report read as "float32 scanline reads return zeros".

The table is now written as soon as the last chunk the header promised has been
written, so a complete image is complete whether or not `Close` follows; the two
files are byte-identical. `Close` still finalises a deliberately short one.

Worth recording: the first test written for this checked the table through
`File.Offsets`, which returns what the *reader* worked out — and the reader
reconstructs a table by scanning when the stored one is unusable. A mutation
restoring the old behaviour showed the test passing on a file no other
implementation could open. It reads the file's own bytes now.

### ~~`PIZChannel` subsampling in tiled and multi-part writers~~ — moot, measured

`TiledWriter` and `MultiPartOutputFile` omit the XSampling/YSampling divides the
scanline path performs when building a `PIZChannel`. The divides turn out to be
unreachable: the format forbids subsampled channels in a tiled image, and the
reference refuses to open one — `channel 'BY': x subsampling factor is not 1 (2)
for a tiled image`. This library used to write such a file happily; since
`Header.Validate` returns `ErrTiledSubsampling` it cannot, and the file is
illegal before the codec ever sees it.

`scripts/validate.sh` keeps both halves measured every run: that the reference
still rejects `scripts/testdata/tiled_subsampled_invalid.exr`, and that this
library still refuses to write another. The multi-part tiled path inherits the
same guard through `Validate`; multi-part *scanline* parts are unaffected, since
subsampling is legal there and the scanline path does divide.

## Next

### ~~Tiled and multi-resolution coverage~~ — done, both directions, levels included

The write direction is now gated. `scripts/tiledgen` writes 24 fixtures — one
level, mipmap and ripmap, both rounding modes, tile sizes that divide the image
and tile sizes that leave partial tiles, a tile larger than the image, a
non-origin data window, and nine codecs — and `scripts/exrtiledump`, linked
against libOpenEXR, reads every level of every one back. It found two defects on
its first run, both of which produced files the reference refuses to open (see
CHANGELOG). Controls run first: the reference's own `exrmaketiled` output must
satisfy the same expectation, and the comparator must fail when it is given a
mismatched pair.

The read direction is now gated too, and it found the worst defect in this
repository's history. exrmaketiled writes 36 fixtures — one level, mipmap and
ripmap, four codecs, tile sizes that divide the image and tile sizes that do
not, and a data window at (17, -9) — `scripts/exrtiledump` reads each with
libOpenEXR, `scripts/exrtileread` reads the same file with this library, and the
two dumps are compared sample by sample. Nothing this library wrote takes part.

Generated level *contents* are gated too, which this file previously called
unmeasurable — "nothing external can say what level 3 should contain". That is
true of the values and false of everything else. `exrmaketiled` generates levels
from the same source, and four things must hold whatever filter either side
chose: the two agree on which samples exist, level 0 is exact because it is the
source, the 1x1 level is exact because it is the image's mean and every
2x2-supported filter preserves it, and the per-level difference never grows with
depth. Measured across seven levels: 0, 0.120, 0.070, 0.026, 0.008, 0.002, 0. A
filter difference averages out like that; a wrong axis or a wrong scale does
not.

Deep tiled files are covered by the deep section below.

This is also the compatibility half of the strategy above: mipmapped output is
what readers that do not know the codestream trick will use, and mipmapped input
is how this library serves proxies from files other tools wrote.

### ~~Window-absolute frame buffer coordinates~~ — done

`Slice` carries the window's minimum as `OriginX`/`OriginY`, `PixelAddr`
subtracts it, and `Base` always points into its allocation. Coordinates are the
ones the data window is expressed in: for a window at (17, -9), the pixel there
is `(17, -9)`.

That is both halves of issue #5 at once. The C++ convention biases the base
pointer so the window's minimum lands at `buffer[0]`, which is not expressible
in Go — the resulting pointer is outside its allocation and the collector
rejects it with "found bad pointer in Go heap". v1.4.4 fixed the crash by
removing the bias, which made coordinates window-relative and moved the problem
onto callers holding image coordinates. Carrying the origin as data keeps the
pointer valid and the coordinates absolute.

`Slice.WithOrigin` declares the origin of a slice built over a bare buffer;
`AllocateChannels` sets it from the window it is given, so callers using it need
nothing. A caller that builds slices by hand over a non-origin window must now
say so, which is the one migration this asks for.

Four defects came out of converting the internal paths, each invisible while
every window started at (0, 0):

- the scanline reader and writer, the tiled reader and writer, and the
  multi-part scanline and tile packers all indexed the frame buffer relative to
  the window;
- `ReadRowHalf` and its siblings held *two* conventions in one function — the
  fast path treated `xStart` as window-relative and the per-pixel fallback as
  absolute, so which one was right depended on the pixel type;
- `RowAddr` initially subtracted `OriginX` as well, naming absolute column zero,
  which for a window at x=7 is seven pixels before the row's own data.

`go test -race ./...` is clean with `checkptr` for windows with positive,
negative and mixed origins, and the gate's off-origin tiled fixtures — a
reference-written ripmap at (17, -9) — read exactly.

### ~~Finish the false-assurance backlog~~ — every mutation is killed

`scripts/mutation/mutations.json` holds 31 mutations across every codec the
package implements — B44, DWA, HTJ2K, PIZ, PXR24, RLE, ZIP, huffman and half —
and the deep, tiled, multi-part, scanline and frame-buffer paths beside them.
Every one is killed by something: 23 by spec-anchored tests added for them, and
8 by tests that were already there. None survives everything.

The 16 that survive the *pre-existing* tests are the measurement, not a
complaint: each is a deviation a round trip cannot see, and each now dies
against an assertion anchored to the specification or to a reference-written
fixture.

Two things the harness caught about itself while this was finished, both worth
keeping. It reports an anchor that no longer matches the source rather than
silently testing nothing — two anchors had rotted under this session's own
edits. And a PXR24 mutation that edited the NaN branch survived a test using
only finite values, which is a mutation aimed at code the test never reaches;
retargeting it at the finite path is what made it meaningful.

### ~~Deep coverage~~ — done in both directions, levels and semantics included

Deep is now gated both ways: `scripts/deepgen` writes deep scanline and deep
tiled fixtures with 0 to 4 samples per pixel, including an entirely empty
scanline and an entirely empty tile, and `oiiotool --dumpdata` reads back every
sample of every pixel; and this library reads deep files the reference itself
wrote. It found seven defects, which together meant the reference rejected every
deep file this library produced and this library rejected every deep file the
reference produced — while `go test ./...` was green, because writer and reader
shared every one of them.

Deep mipmap and ripmap levels are written and gated. `DeepTiledWriter` sized its
offset table for one level and indexed it by `tileY*tilesX + tileX`, so every
level after the first overwrote the first one's slots — while the reader had
always derived the index per level, so the two disagreed the moment a second
level existed. Both now use one derivation. A second defect sat behind it: the
writer captured the tile description at construction, so a caller who asked for
a mipmap through `SetTileDescription` got a single-level file and no indication.
`scripts/exrdeeptiledump` reads all 6 mipmap levels and all 36 ripmap levels
back through libOpenEXR; oiiotool cannot, because `--selectmip` does not compose
with `--dumpdata` for deep images and every level but the first comes back
empty.

Deep parts in multi-part files are written and gated, which the section below
covers from the other side.

Deep sample semantics are asserted as far as they can be. `deepImageState` is a
typed attribute now — the reference reads back what this library writes — and
`VerifyDeepImageState` checks that the samples actually satisfy the claim, since
nothing in the format does: a file declaring "tidy" over unsorted or overlapping
samples is accepted by every reader and shows up much later as a composite that
is subtly wrong. Alpha premultiplication remains a convention this library
neither imposes nor checks, which is what the reference does too.

### ~~The multi-part cases the gate does not reach~~ — none remain

Multi-part files are now gated: `scripts/multipartgen` writes parts that differ
in data window, compression, channel layout and storage type, and the reference
reads each one back sample for sample. Five defects came out of it, all in
CHANGELOG.

The read direction is gated too: oiiotool writes multi-part fixtures — a
scanline pair differing in pixel type and channel layout, and a pair with tiled
parts — `scripts/exrmpread` reads them with this library into PFMs, and the
reference is asked for the same channel of the same part with every difference
threshold pinned to zero. The part count is checked as well, so a reader that
finds one part in a two-part file fails rather than passing on the part it did
find. Writing the fixture measured something on its own: the reference refuses
parts that disagree about the display window, which is the rule
`NewMultiPartWriter` enforces as `ErrConflictingAttributes`.

Ripmapped tiled parts are gated too: `scripts/mpripgen` writes a scanline master
beside a ripmapped tiled part, and `scripts/exrtiledump -part 1` — libOpenEXR
addressing one part of a multi-part file — reads all 49 of its independent x and
y levels, 48387 samples, exactly. oiiotool cannot serve as the oracle there,
because `--selectmip` addresses levels by a single index and a ripmap has none.

Multi-level parts are gated in the read direction too, which this file called
impossible: "oiiotool writes a one-level file for `-o:mipmap=1` and drops levels
on `--siappend`, so no reference-written multi-level multi-part fixture could be
produced at all". It named the wrong tool. `exrmaketiled` generates the levels
and `exrmultipart -combine` assembles the file, both from OpenEXR itself, so the
fixture is reference-written end to end — and this library reads all 7 mipmap
levels and all 49 ripmap levels of it exactly.

Subsampled channels are handled and gated. `buildScanlineData` packed the full
width for every channel, so a channel with `XSampling` 2 — which stores every
second column and contributes half as many samples per line — made the chunk
longer than the format says and put every channel after it at the wrong offset.
It now packs each channel at its own width, and `NewMultiPartWriter` refuses
`YSampling` above 1, which removes whole rows and which this library's chunk
layout cannot express, exactly as `ScanlineWriter` refuses it.

The oracle there is `scripts/exrpartdump`, linked against libOpenEXR, because
oiiotool cannot read subsampled channels at all: it refuses the file with
"Subsampled channels are not supported" and exposes only the unsubsampled parts
of a multi-part file containing one — which would have measured nothing while
appearing to pass. Measured: 6912 samples across 1x, 2x and 4x channels in one
part, all exact.

Deep parts are handled and gated. `MultiPartOutputFile` exposed only
`WritePixels` and `WriteTile`, so this library could not write one at all — a
gap in the writer rather than in the fixtures. It has `SetDeepFrameBuffer` and
`WriteDeepPixels` now, sharing the single-part writer's chunk packing rather
than repeating it, and the multi-part version field sets the deep flag when any
part is deep, which it previously hardcoded false.

The first attempt produced a file the reference refused for *every* part, with
"Some scanline chunks were missing or corrupted" naming neither the part nor the
cause. The chunks were well formed and entirely empty: `getSortedChannels` reads
a field the packer had not been given, returned nil, and the sample loop wrote
nothing — packed and unpacked sizes both zero. Comparing the bytes against a
file `exrmultipart` assembled from the same data is what found it. The packing
now refuses a chunk with no channels rather than producing one.


## Later

### ~~Features libOpenEXR has and this library does not~~ — every entry implemented and gated, or declined with its reason

From the parity audit of 2026-08-19, which read the OpenEXR 3.4.14 headers
rather than working from recollection. None of these are wrong answers — they
are things the reference offers that this library simply lacks, so they fail
loudly or not at all rather than silently. That is why they are here and not in
the goal that covers the audit's defects.

**Convenience and utility APIs.** ~~`isComplete()`/`partComplete()`~~ and
~~`updatePreviewImage`~~ landed in v1.4.27.

`IsComplete`/`PartComplete` answer libOpenEXR's question — "did the writer
finish?" — rather than the easier one this package could have answered. It
rebuilds a damaged offset table at open time, so completeness computed after
that repair would report true for anything readable; the flag is captured
before reconstruction, and a test zeroes a table entry and asserts both that
the file still reads and that it reports incomplete.

`UpdatePreviewImage` replaces a thumbnail in place, which is the whole point:
the alternative is rewriting a frame that may be hundreds of megabytes on
shared storage to change a few kilobytes. Same-dimensions only, as the
reference requires, so no chunk offset moves. It is gated externally because
an in-place write into the middle of a header corrupts a file silently when
the offset is wrong by one attribute — this library would still parse the
result through its own reconstruction, and only libOpenEXR can say otherwise.
Mutation 58 lands the write eight bytes early, on the dimensions instead of
the pixels, and is killed by that check.

~~The tiled-RGBA writer~~ landed in v1.4.28. `TiledRGBAOutputFile` takes an
image and produces a tiled file, optionally with a full mipmap pyramid, box
filtered as the reference's own does. The pyramid is gated by libOpenEXR rather
than by this library reading its own output, on a checkerboard fixture chosen
because it is the content that can tell filtering from decimation: level 1 of a
checkerboard is uniform 0.5 under a box filter and 0 or 1 under point sampling,
and every structural check — level count, level sizes, readable tiles — passes
either way. `oiiotool --selectmip 1` reports 0.5. Mutation 59 point-samples the
reduction and dies against that.

~~The OpenEXRUtil `Image` layer~~ landed in v1.4.29: `ReadImage` and
`ReadImageFrom` return a whole part as one float32 plane per channel, addressed
in the data window's own coordinates. It is checked against the frame buffer
path rather than against itself, because a convenience reader that agrees only
with itself can place every sample consistently wrong — which is what the RGBA
reader's missing slice origin did, and what four separate plane-coordinate
defects did before that. Mutation 60 indexes from (0,0) instead of the window.

Three things it refuses rather than guesses at, each by name: a subsampled
channel (a plane per channel has nowhere to put one, and resampling would make
the convenience layer quietly lossy where the layer below it is not), a deep
part, and a UINT channel holding values above 2^24, which float32 cannot
represent exactly — an object-ID channel that silently loses its high bits is
noticed three departments downstream. It also allocates through
`AllocateChannelsLimit` rather than `AllocateChannels`, because the latter
returns an empty frame buffer past the allocation limit and reading into one
yields a black frame with no error.

The deep half of that layer is not built: `DeepImage` is a different shape —
variable samples per pixel — and the deep readers and compositor already cover
what it would wrap. That is a stated decision rather than an oversight.

No C core API (`OpenEXRCore/`) and no cgo binding, which is a deliberate
difference rather than an omission — this library exists to be pure Go — but
callers porting C code should know it.

~~**Command-line tools.**~~ All three exist and are gated against the reference
tools of the same name, in v1.4.30. `cmd/` also carries `exr2aces`,
`exrcheck`, `exrenvmap`, `exrheader`, `exrinfo`, `exrmaketiled`, `exrmetrics`,
`exrmultipart` and `exrmultiview`.

Building them found the defect that justifies the item. Our `exrmakepreview`
used the tone curve OpenEXR's *documentation* gives — which the documentation
itself describes as "a simplified version of what exrdisplay does" — while the
shipped `exrmakepreview` binary applies a soft highlight knee on top. The two
agree exactly at 0.18, the exposure pivot, and diverge further the brighter the
sample: 129 against 134 at 0.5, 164 against 184 at 1.0, 200 against 252 at 2.0.
2304 of 3072 preview bytes differed. Every structural check passed either way —
valid file, right attribute size, right dimensions — and a smoke test at mid
grey would have called it correct. An EXR is scene-linear and unbounded, so the
knee is the difference between a preview of a frame with a highlight in it and a
preview of a white patch.

~~**The RGBA convenience reader refuses a non-zero data window origin.**~~ Fixed
in v1.4.26. The refusal was real and was measured before being fixed — "frame
buffer does not cover the requested pixels", from the frame buffer rather than
from anything downstream, which is why this sat here rather than in the defect
list. The slices carry the data window's origin now and the returned image's
`Bounds()` is the window, so a cropped render composites back where it belongs;
a file at origin (0,0) is unaffected. Mutation 57 zeroes the origin again and
is killed only by the crop-window test.

~~**The ID manifest is absent, not wrong.**~~ It is read now, in v1.4.33. Two
audit passes disagreed on whether the attribute name was wrong or only the
payload invented; measured, both were mistaken — there was no idmanifest type
at all, and an unknown type is preserved as raw bytes byte-for-byte, so a
reference-written manifest survived a round trip untouched and unread.

The format is undocumented, so it was decoded from a file the reference wrote
and every field checked against `exrmanifest`'s own printed output for that
file: an 8-byte uncompressed size, a zlib stream, then a version, a
prefix-compressed string table, three integers, and a group per set of channels
sharing a table. The strings are stored sorted so each can be written as a
shared-prefix length plus the remainder — "blob/big", "blob/medium",
"blob/small", "blue" — and **the IDs are deltas from the preceding entry**,
which is the reason the table is sorted at all. `cmd/exrmanifest` prints the
decoded table now instead of a hex dump.

What makes that trustworthy rather than plausible is two things, because a
misread of an undocumented format usually produces values that look fine. The
parse must land exactly on the last byte of the inflated body, which a field of
the wrong width will not do. And the gate compares against the reference tool's
own output including the **last** row: the IDs being delta-encoded means a
decoder that reads them as absolute values is right on row one and wrong on
every row after it. Mutation 65 does exactly that and is killed only by that
comparison.

Two single-byte fields are carried without being named. They take one value
each in the only file available to read, so calling them "lifetime" or
"hashKind" would be a guess in an exported field; they are preserved so the
bytes can be reproduced, and the round trip would notice if they were not.

**Writing a manifest is not implemented.** Reading is the half that matters for
interoperability — a manifest another tool wrote is now usable here — and
writing one would mean emitting a format whose two unnamed fields this library
cannot yet set from anything but a file it read. That is recorded here rather
than attempted, on the same principle as the RGN reconstruction next door: a
format guess that cannot be verified does not belong in a writer.

~~**Header validation is looser than the reference's.**~~ Fixed in v1.4.21, and
the boundary was measured rather than taken from this paragraph, which had it
both incomplete and slightly wrong. The reference refuses a pixelAspectRatio of
zero, negative, NaN or +Inf, an empty display window, and a negative
screenWindowWidth — the last of which this paragraph missed — and it *accepts* a
screenWindowWidth of zero and of NaN, so refusing those would have been a
divergence of its own. `Validate()` now refuses exactly the reference's set,
gated with hand-built violating files the reference is asked about directly,
control first: the first builder packed its attribute sizes big-endian and every
file it made was refused for that instead, which is what a vacuous refusal
check looks like.

Done when each of these is either implemented and gated against the reference,
or recorded here with a stated reason for not doing it — the C core API being
the obvious candidate for the latter. **That bar is met.** `isComplete`,
`updatePreviewImage`, the tiled-RGBA writer, the OpenEXRUtil `Image` layer, the
three command-line tools, the RGBA reader's crop window, header validation and
the ID manifest are implemented and each has its own named line in the gate's
output. Declined with a reason: the C core API, because this library exists to
be pure Go; the deep half of the `Image` layer, because a deep part is a
different shape and the deep readers already cover it; and writing an ID
manifest, because two of its fields cannot be set from anything but a file that
was read.

The audit that produced this list was right about the gaps and wrong about two
of the details — the command-line tools already existed, and the ID manifest was
absent rather than misnamed. Both corrections are recorded above rather than
quietly fixed, because a list that was wrong twice is worth knowing about the
next time one is written.

### Quality layers, blocked below the format

Writing a chunk in several quality layers would let a reader decode a prefix of
them and get a lower-bitrate version of the same file: bitrate-scalable playback
from the original frames, with no proxy to generate, store or keep in sync. It
is the mechanism JPEG 2000 has for exactly this.

The mechanism works. Decoding a rate-allocated three-layer codestream of
half-float content, the first layer alone is 23.5% of the code-block data and
its worst error is 0.8% of the true value, with no pixel more than 10% off.
Truncation perturbs each coefficient by a bounded amount, and a float's bit
pattern is roughly logarithmic in its value, so a bounded error there is a
bounded *relative* error in the sample — the right behaviour for HDR, and not
the reduced-resolution case, which averages bit patterns across discontinuities
and fails badly. That distinction was measured rather than assumed, after the
opposite assumption had already cost this project a working capability.

Two things block it, and the second is not ours to fix.

This encoder writes the layers but does not rate-allocate between them:
everything lands in the first, so a truncated read returns the whole image and
saves nothing. That is real work — rate-distortion optimisation over the
code-block contributions — and it is the smaller problem.

The larger one is that libOpenEXR cannot read a multi-layer chunk at all. Its
HTJ2K support is OpenJPH, which refuses the file outright: *"The current
implementation supports 1 quality layer only. This codestream has 4 quality
layers"*. So even a perfect encoder would produce files nothing else opens,
which is not a trade like the precinct partition — that one the reference reads
exactly. `HTJ2KEncodeOptions.QualityLayers` therefore refuses, with the
reference's own error as the reason.

Done when OpenJPH reads more than one layer, and then when this encoder
allocates between them and the saving is measured on real plate content rather
than on the synthetic ramp above.

### ~~Lossy codec tolerances derived rather than measured~~ — they already were; now they also bite

This item was stale when it was closed: the gate's header has carried the full
derivations for some time — PXR24 from the format's 24 bits, B44 from the
6-bit-difference step at the smallest fitting shift (2^-5 per single-binade
block), DWA from the quantiser's base error times the JPEG luminance table over
its smallest entry (sum 3688, min 10, verified against the table in the source)
times the DCT basis peak and the coding domain's slope — and every lossy row
prints the measured maximum beside the derived bound on each run.

What was missing was teeth at the level the mutation harness reaches, and
adding them measured the item's own thesis. The derived bounds are now asserted
in Go (`TestB44ErrorWithinDerivedBound`, `TestDWAErrorWithinDerivedBound`, worst
observed 0.00195 and 0.00488 against ceilings of 0.03125 and 0.1 — the headroom
is stated, not hidden). Mutation 55 halves the B44 decoder's bias, offsetting
every sample by up to four times the derived bound.

**This paragraph claimed more than it had, and v1.4.26 corrects it.** It said
the pre-existing round-trip tests survived that mutation. They split:
`TestB44RoundtripSimple` survives, its fitted 0.1 tolerance being wide enough to
pass a quarter-bias reconstruction, and `TestB44RoundtripVaried` catches it. The
original claim came from a manifest entry naming `TestB44Roundtrip`, which does
not exist — the harness ran no test, reported notfound, and notfound was not
killed, so an absent test certified the conclusion. The harness verifies every
name against the source now, and that check found five more entries in the same
state. The narrower true statement still holds: a fitted tolerance can be wide
enough to miss a real defect, and a derived ceiling does not move.

Also fixed on the way: the first version of the new fixture was a gentle ramp
that B44 reproduced with zero error, because every block fitted its differences
at shift zero. A bound test whose subject never quantises measures nothing; the
fixture now forces a real shift in every block and the log prints a live
number.

### ~~Attribute and metadata conformance~~ — asked, and the answer was yes

The reference had never been asked whether it agrees with this library's
serialisation of the less common attributes. It has been asked now, in both
directions, about every type this library models: chromaticities, envmap,
keycode, timecode, rational, string, stringvector, double, the float matrices
and the integer and float vectors. `exrheader` prints back every value this
library writes — asymmetric values, chosen so a swapped pair or a transposed
matrix cannot compare clean — and this library parses back every value
`exrstdattr` writes, the timecode's TV60 BCD packing included.

The fear was earned but, for these types, unfounded — and unverified is the
condition that matters, because the one time the question *was* asked before,
the answer was no: floatvector carried a count prefix in both directions with
the tests asserting the wrong format as the expectation (v1.4.15). The gate now
asks permanently, and a symmetric mutation — greenX and greenY swapped in
reader and writer alike — survives the round-trip tests and dies only against
the wire-order test and the gate, which is the measurement that the new checks
see what the old ones could not.

ID manifests are deliberately not in the list: this library has no idmanifest
type at all, and an unknown type is preserved as raw bytes byte-for-byte
(pinned in v1.4.15). Both of the parity audit's descriptions of the manifest —
a wrong attribute name, an invented payload — were wrong; the measured state is
absent-but-preserved, and implementing it lives in the features item above.

### ~~Restore a vectorised B44 pack~~ — 32-bit lanes, and the narrowing step was the trap

`shiftRoundSIMD` is SSE2 again, computing in 32-bit lanes what the removed
routine computed in 16, which is what the reference does in `int`. All three
completion conditions are met: byte-identical to `refPackB44` over the
spec-vector corpus, and verified by running the suite under GOARCH=amd64 rather
than by inspection — the whole suite, not only the B44 tests.

The interesting part was not the arithmetic but the narrowing. `PACKSSDW`
saturates at 32767, so the obvious pack would have clamped exactly the wide
blocks this rewrite exists to serve — the same class of defect as the original,
one instruction further along — and `PACKUSDW` is SSE4.1, outside amd64's SSE2
baseline. Each lane is biased into signed range before packing and XORed back
after, which is exact across the full unsigned 16-bit range on plain SSE2.
Mutation 56 removes that bias, and **the pre-existing B44 round-trip and
spec-vector tests survive it** — their blocks are too narrow to saturate. Only
the new lane-width test, whose fixtures span the range that used to wrap, dies.

Measured on the same machine (Rosetta, so directional rather than native):
`BenchmarkPackB44` 271.8 to 202.9 ns/op, a 25% saving, and `BenchmarkB44Compress`
182.8 to 213.4 MB/s. The item estimated 23%.

The mutation harness gained something permanent here too: a test may now name a
`goarch`. Architecture-specific assembly is otherwise invisible to it — a
mutation applied to `b44_amd64.s` changes nothing an arm64 test run can see,
and would have been reported as survived-by-everything rather than as
not-built.

### ~~Performance~~ — re-measured against the C++ implementation, and the first reading was wrong

The item asked for fresh numbers against libOpenEXR. `scripts/exrbench` (Go)
and `scripts/exrbenchcpp` (C++) write and read the same 1024x1024 RGB half
image, from the same sample function written out in both languages, best of
five. Milliseconds, this machine, 16 cores:

| codec  | ours write | C++ 1 thread | C++ 16 threads | ours read | C++ 1 thread | C++ 16 threads |
| :----- | ---------: | -----------: | -------------: | --------: | -----------: | -------------: |
| zip    |       3.77 |        12.34 |           1.59 |      5.87 |         1.75 |           0.35 |
| b44    |       3.40 |        14.54 |           1.92 |      6.81 |         2.55 |           0.44 |
| piz    |       8.53 |        24.11 |           3.06 |      8.63 |        12.78 |           1.41 |
| dwab   |     457.47 |        64.91 |          16.86 |     74.51 |        14.17 |           3.74 |

Three findings, and the framing matters as much as the numbers. **libOpenEXR
defaults to no worker threads at all**; this library's scanline writer encodes
chunks in parallel. So the middle column flatters us and the right-hand one is
the fair fight — against which we lose everywhere. Quoting only "3x faster than
libOpenEXR on ZIP writes" would have been true and misleading, which is why
both settings are in the table.

~~**Reads are the weak side.** They are single-threaded here...~~ **That was
wrong, and the way it was wrong is the useful part.** Reads are not
single-threaded: `ParallelForWithError` spawns one goroutine per worker, each
taking a contiguous run of chunks, and it has done all along.

The 1.8x scaling that produced the claim came from an instrument that measured
setup. Both `scripts/exrbench` and `BenchmarkRead_ZIP_Half` open the file and
allocate the caller's frame buffer inside the timed region; for a 1024x1024
three-channel half image that allocation is 6 MB, and the parallel decode was
about 900 microseconds of a 5.9 millisecond "read". Timing `ReadPixels` alone,
against a destination the caller already owns:

| GOMAXPROCS | 1 | 2 | 4 | 8 | 16 |
| :--------- | --: | --: | --: | --: | --: |
| ns/op      | 5377187 | 2669920 | 1393313 | 769171 | 694177 |
| speedup    | — | 2.01x | 3.86x | 6.99x | **7.75x** |

Reads scale 7.75x, not 1.8x. The remaining gap to libOpenEXR is per-core speed
— about 3x at one thread — not threading, and that is a different piece of work.

Three candidate causes were tested; two were wrong. The per-chunk defensive copy
is not waste: removing it produces "compression: corrupted ZIP data", because
the non-mmap path returns one reusable buffer that the next chunk overwrites,
and it accounts for 0.91% of allocations rather than the bulk. Per-chunk
goroutine dispatch is not the cost either: coordinating 64 chunks measures
3.7 microseconds against a 716 microsecond read, 0.52%.

What was real: `decompressChunk` allocated its destination fresh on every chunk,
on every codec path. Pooling it with an explicit release took the read from
6,842,306 bytes to 124,182 — 98% less — and 1,000,517 ns to 709,040, 29%
faster. The release ordering is guarded by mutation 66, which is killed only
under `-race`: `Put` does not invalidate the slice, so a plain run usually wins
the race and reports nothing. The harness learned to run a test under the race
detector for exactly that reason.

**DWA encode is the outlier**: 7x slower than single-threaded C++ while ZIP
encode is 3x faster on the same comparison — an asymmetry that is a property of
this codec's inner loops, not of the language. Profiled at 1500 iterations,
`dwaQuantize` is 56% flat, and the cost is its twenty-candidate search per
coefficient rather than anything around it. Removing the closure and the
`math.IsInf` calls from it changed 2.40 ms/chunk to 2.48 — noise. That negative
result is recorded in the function and in `BenchmarkDWACompressChunk` so the
next attempt starts from the search rather than repeating the cheap fix.

Optimising DWA encode and parallelising reads are real work with conformance
risk, and belong to a goal about speed rather than to this one about
measurement. The bar here was to re-measure; the numbers above, the benchmark,
the two tools and the gate's reported ratio are what that produced. The gate
prints the write ratio on every run and fails only past 50x, because a
threshold on a shared machine is a check that gets excused later.

## Dependency note

HTJ2K support requires go-jpeg2000 v1.5.6, which this module pins. Earlier versions cannot emit
a codestream the reference accepts, for two reasons that were measured:
`EncodeHalf`/`EncodeFloat` ignored `Options.HighThroughput` so Rsiz bit 14 was
never set, and the NLT segment was written short. `scripts/validate.sh` excuses
the six HTJ2K rows only for a build resolved at exactly v1.3.0, and reports a
row that passes while excused as a closed gap — the excuse cannot outlive the
defect.
