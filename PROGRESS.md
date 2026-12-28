# go-openexr Progress Tracker

## After 1.4.39: what the long-code fix turned up

### Date: December 27, 2026

Branch: `gh-8-followup`, created from fa29f8c, which is d8474b8 (v1.4.39) plus
the four `exrcheck` commits. Closed December 27: fast-forwarded into main at
d24f9c5 through pull request 10 and tagged v1.4.40. CI passed on the pull
request and again on main, 10 of 10 jobs each: both gates at 287 checks with
none failed or skipped, and 96 mutations as declared. It collected five topic
branches, each in its own worktree under `.worktrees/`:
`followup-exrcheck`, `followup-fixtures` and `followup-huffman` from d8474b8,
`followup-piz-ysampling` from 1f92f84 and `followup-htj2k` from fa29f8c. Their
commits were cherry-picked here, `exrcheck` first, then the fixtures, PIZ,
HTJ2K and Huffman. The topic branches and their worktrees are still in place;
`followup-huffman` is the one to keep.

Working issue 8 left a list of things seen and not touched. Going through it
found two defects that return wrong pixels with no error, both older than
1.4.39 and neither caused by it.

**PIZ with a vertically subsampled channel**

- [x] `pizChannelContiguousToScanline` and `pizScanlineToChannelContiguous`
      counted a row of every channel on every scanline. With a ySampling above
      1 the size they worked out was wrong, and both returned the data
      unrearranged ("to avoid panic"). The reader handed channel-ordered bytes
      up as scanlines and the writer compressed scanline-ordered bytes. On
      `Flowers.exr` rewritten as PIZ by `exrmetrics` (OpenEXR 3.5.5), 796,051
      of 863,184 samples read wrong, and the reference read the same number
      wrong from the PIZ file written here. ZIP through the same harness was 0
      both ways. Both are 0 now. One `pizChunkLayout` serves both directions,
      and a size that does not match is `ErrInvalidChunkSize`.
- [x] Reads were wrong in every release tested back to v1.0.7. Writes produced
      files the reference accepts and misreads from v1.4.16 to v1.4.39; before
      13a739c the reference refused them outright. `YCOutputFile` defaults to
      ZIP, so it takes a caller who chose PIZ.
- [x] The two mistakes mirrored, so those versions read their own files back
      correctly. A subsampled PIZ file written by v1.4.16 to v1.4.39 now reads
      here as it reads everywhere else: wrong, with no error. Measured on a
      v1.4.39-written `Flowers.exr`: 0 samples wrong read by v1.4.39, 796,051
      read by this branch, the same 796,051 as the reference decodes it.
      Nothing in the file says which it is, and there is no repair path. The
      way to recover one is to read it with v1.4.39 or earlier and rewrite it.
- [x] Why the gate missed it: its subsampled section wrote 16x16 images, and a
      PIZ chunk that small does not shrink, so it was stored raw and the codec
      never ran. The same was true of every ZIPS chunk. The section now writes
      60x42 images at 2x1, 1x2, 2x2 and 2x3 for six codecs and fails if any
      chunk is stored raw.
- [x] Six reference-written fixtures (`subsamp_*_piz.exr`), compressed by
      `exrmetrics` from sources written byte by byte by `scripts/subsampsrc.py`,
      since `oiiotool` cannot open a subsampled file.

**HTJ2K files the reference writes**

The README said no reference-written HTJ2K file could exist, because
OpenImageIO cannot write one. `exrmetrics --convert -z htj2k32` writes them, and
the read direction had never been checked against one.

- [x] Files from OpenEXR 3.5 read as wrong pixels with no error: 17,020 of the
      22,720 samples in the two `grad_half` fixtures. OpenEXR 3.5 divides each
      tile into one tile-part per resolution, and go-jpeg2000 before 1.6.0
      decodes only the first. Bisected to go-jpeg2000 91963f5, first tagged
      v1.6.0-beta.1; v1.5.7 to v1.5.12 behave as v1.5.6 does. Joshua's
      decision, December 27: stay on the stable v1.5.x and return an error
      until 1.6.0 is final.
      `htj2kCheckTileParts` walks the tile-part headers before every decode.
      A divided tile whose later parts hold only empty packets, which is a
      chunk of constant color, loses nothing and still reads.
- [x] A UINT channel read as the bits of a float: 429497 came back as
      1221703456. OpenEXR stores UINT as plain unsigned integers with no NLT
      segment; this library decodes 32-bit data through `DecodeFloat` and
      stored the result's bits, which is right only for a component under NLT
      type 3, the form this library writes. go-jpeg2000 has no 32-bit integer
      decode at v1.5.6 or at its main, so this is refused too, and the bump
      will not change that.
- [x] One exported name, `compression.ErrHTJ2KUnsupported`: valid data the
      reference reads and this package cannot decode. The two refusals above
      wrap it, and so do the two that already existed (HALF mixed with 32-bit
      channels, and subsampled channels).
- [x] The gate reads what the reference writes: half, float and uint at both
      block sizes, each read exactly or refused with that error, and a refusal
      passes only for a UINT channel or a divided tile. Against OpenEXR 3.5.5
      all six are refused. Against a locally built 3.4.0, whose tiles are not
      divided, half and float read exactly and uint is refused.
- [x] With go-jpeg2000 v1.6.0-beta.5 swapped in through a scratch module, the
      reference's HALF and FLOAT files read exactly and its UINT files return
      an error from go-jpeg2000.

**The gate itself**

- [x] `gap` was called in twenty places in `scripts/validate.sh` and defined
      nowhere. A reference tool that was missing printed "command not found"
      and its check dropped out of the run and out of the summary line, under
      `STRICT` as well. The two gate logs kept from the v1.4.39 runs reach none
      of the twenty. It is defined now and counts as a skip.
- [x] The first CI run of this branch failed both gates on three of the new
      subsampled cases: zip, piz and pxr24 at 2x3, 540, 240 and 540 of 3360
      samples. The files are right. libOpenEXR 3.4.0, which CI builds, puts a
      subsampled channel's rows one line too early in the caller's buffer when
      a chunk of several scanlines starts between two of them and is read in
      one call. Reproduced here against a local build of 3.4.0: it reads a ZIP
      file its own `exrmetrics` wrote with the same 540 samples out of place,
      and 3.5.5 reads that file exactly. The line at fault is in
      `generic_unpack` in OpenEXRCore's unpack.c, in the source from 3.3.0 to
      3.4.13; 3.4.14 and 3.5.0 replace it. Read a line at a time, 3.4.0 agrees
      with this library on all 24 cases, so `exrpartdump` has `-lines` and the
      section uses it. The whole read is still run and reported, and fails on
      a release that has the fix.

**`exrcheck`**

- [x] It kept its own account of how many bytes a chunk holds and disagreed
      with the readers twice: it rounded every mipmap and ripmap level up
      whatever the header said, and it gave chunks stored raw to the RLE and
      ZIP decoders. Eighteen valid files were reported INVALID, six of the
      corpus's noise files and twelve written by `exrmaketiled`. It now takes
      level sizes and tile counts from the header and shares
      `internal/chunkgeom` with the readers. Over 83 files, the repository's
      and twelve more from `exrmaketiled`, it agrees with `oiiotool` on every
      one `oiiotool` can open: 78 valid and 3 refused by both. The other two
      have subsampled channels.
- [x] It accepts both HTJ2K compressions, which it did not know.
- [x] Eight tiled fixtures with levels (`tiled_{mip,rip}_{down,up}_{zip,piz}`),
      written by `exrmaketiled`.

**Fixtures that were never valid**

- [x] `comp_rle.exr`, `comp_piz.exr` and `tiled.exr` directly under
      `exr/testdata/` were written by an early version of this library. The
      reference refuses the first two. It reads the third as noise with 325
      NaNs: v1.0.0's tile writer ran ZIP's two passes in the wrong order and
      without the predictor's bias, 9 tiles of 9. The tests that read them
      logged the errors as warnings. All three are replaced by files the
      reference's tools wrote (`scripts/gen-reference-testdata.sh`), and every
      file in that directory is now held to what the reference decodes from it
      (`exr/testdata/reference_hashes.golden`; a crop for the two DWA files).
      No library defect came out of making those tests assert.
- [x] `exrutil.ValidateFile` never decoded a chunk, and its comment said
      "comprehensive validation". The comment and the README say what it does;
      its behavior is unchanged.

**Huffman cases the reference refuses**

`scripts/hufref/run.sh` compiles the reference's `internal_huf.c` as it is and
runs each test vector through `fasthuf_decode` and `hufDecode`. Every verdict
below was run, on v3.4.0 and v3.5.5. Which decoder a reader gets is fixed when
OpenEXR is compiled: the fast one on x86, x86-64 and Apple clang for blocks of
more than 128 bits, the slow one everywhere else.

- [x] A run that passes the last value was cut short and returned as complete.
      Both decoders refuse it. `ErrHuffmanOverflow`.
- [x] A zero run in the packed code table that passes the last symbol was cut
      short. Both refuse it.
- [x] Code lengths that are not a prefix code under the reference's canonical
      numbering are refused when the table is built. The two decoders disagree
      on these and return different symbols where both accept. Books that are
      prefix-free but incomplete, and 58-bit codes, are still accepted.
- [x] `PIZDecompress` and `PIZDecompressBytes` parsed the Huffman block
      themselves and did not check the bit count against the bytes present.
      They call `hufDecompressInto` now, as the readers' path always did.
- [x] `DecodeInto` returned nil for no input and a non-empty buffer.
- [x] A code or run count that starts inside the declared bits and ends past
      them, inside the stream's last byte, decodes. 1.4.39 made that an error;
      the fast decoder reads all of these and the slow one the long codes.
      This reads one thing no reference path does: a short code across the
      end of a block of 128 bits or fewer, which only the slow decoder sees.
      Every bit read is in the buffer, and the slow decoder's own boundary is
      the width of its lookup table, so it was not copied.
- [x] A run count of 0 stays a no-op, as in `hufDecode`, and is pinned.

Decided on December 27:

- [x] **Bits declared after the last value are still not read.** `hufDecode`
      refuses them. `fasthuf_decode` stops at the last value, so on x86-64 and
      macOS the reference reads a block whose writer counted its padding, with
      the right output, and rule 3 of docs/CONFORMANCE.md says such a block is
      read. `compression/huffman_trailing_bits_test.go` now holds that in
      place: 26 vectors with both reference decoders' verdicts, checked by
      `scripts/hufref` at v3.4.0 and v3.5.5 (117 blocks in all), and a
      mutation that refuses the leftover, which only the new tests kill.
      The decoder reads more than any reference build does here: a leftover in
      a block of 128 bits or fewer, one of 160 bits, and bits declared with no
      values wanted. Nothing separates those from what the fast decoder reads
      but how its 64-bit words happen to load. They are the first thing to
      tighten if this is ever made stricter.
      The stricter reading stays written and tested as 5041269 on
      `followup-huffman`. Keep that branch when the others are removed. It
      reorders the decode loop, so it wants the benchmark that
      `DecodeIntoWithBits` does not have before it goes in.
- [x] **`compression.ErrHTJ2KUnsupported` stays as it is**: exported, a
      sentinel, under that name. `ErrDwaUnsupported` is its neighbor for the
      same kind of refusal. When go.mod moves to go-jpeg2000 1.6.0, that
      module's `ErrUnsupportedFeature` gets wrapped in it; the header of
      `compression/htj2k_tileparts.go` has the steps.
- [x] **It comes out as 1.4.40.**

Waiting for Joshua:

- `CHANGELOG.md` opens by saying the project adheres to Semantic Versioning.
  The rule in use is that an additive release stays a patch, and 1.4.40 adds an
  exported name in one. The sentence wants his wording or removal.
- The README's first line says "every compression codec". The feature list and
  the status section now say "through OpenEXR 3.4"; the opening line is his.

Measured gaps, recorded rather than omitted:

- `scripts/validate.sh` was run whole on this branch, on macOS arm64 against
  Homebrew OpenEXR 3.5.5 and OpenImageIO 3.2.3: 288 checks, 287 passed, none
  skipped. The one failure is `staticcheck`, whose installed build cannot read
  Go 1.27's export data and stops before it looks at any code. The mutation
  harness ran whole as well: 95 mutations, 309 test runs, every one as its
  entry declares. That run was against 3.5.5 and could not see what CI's
  3.4.0 does with the 2x3 cases; see "The gate itself" above.
- Go 1.23 and 1.24 were used for `./compression` only.
- B44 and B44A still refuse a channel with ySampling above 1, in both
  directions, and the multi-part writer refuses one for any codec. The
  reference reads and writes them. DWAA was measured and is right: `Flowers.exr`
  written here as DWAA reads back through the reference as close to the source
  as the reference's own DWAA.
- `Header.Validate` and the writers accept a data window that is not a multiple
  of a channel's sampling. The reference refuses such a file.
- The readers refuse an image more than 65,536 pixels on a side, which the
  reference reads, and accept a chunk longer than its samples, which it
  refuses.
- `exrcheck` does not decode PXR24, B44, DWA or HTJ2K chunks, so damage inside
  one passes, and it does not look inside multi-part or deep parts.
- LJ2K and ZSTD (compressions 12 and 13 in OpenEXR 3.5) are not known to this
  library. `exrmetrics` 3.5.5 writes both. Reading the ZSTD file returns
  "compression not yet implemented: unknown". Reading the LJ2K file returns
  `ErrInvalidChunkSize`, which calls a valid file damaged.
- An undivided HTJ2K codestream that uses PPM or PPT would be decoded with its
  packed packet headers ignored. No reference writer produces one. It is one
  of a family: go-jpeg2000 before 1.6.0 reads several features OpenEXR's
  writer does not use as wrong samples with no error, and 1.6.0 refuses them
  by name. They are not guarded one at a time here; the README says where the
  HTJ2K guarantee stops.
- Reading the reference's UINT HTJ2K files needs a 32-bit integer decode in
  go-jpeg2000, which is work in that repository.
- DWA is held to the reference on a 32x32 crop, and the deep fixture on sample
  counts, not values.
- `DecodeIntoWithBits`, the function PIZ and DWA decode through, has no
  committed benchmark. `BenchmarkFastHufDecoderDecodeInto` times `DecodeInto`,
  which no codec calls. Copies of the loop from each commit, timed in rotation
  in one binary, showed no commit here slower than d8474b8, on a machine too
  loaded to resolve less than about 4%.

## PIZ and DWA: long Huffman codes decoded short, with no error

### Date: December 27, 2026

Branch: `gh-8`, created from 82ba14a for the report in issue 8. Closed
December 27, 2026: fast-forwarded into main and released as v1.4.39.

An outside report: a 4096x2048 PIZ HDRI (ambientCG DayEnvironmentHDRI009, 4K)
decoded with horizontal bands, and the same pixels stored as ZIP decoded
correctly. Reproduced before anything was changed. Against an uncompressed copy
of the file written by `oiiotool` (OpenEXR 3.5.5), 28 of its 64 chunks differed,
11,009,892 of 33,554,432 samples, and no call returned an error. `go test ./...`
was green.

The cause, which the report had right:

- [x] `FastHufDecoder` moved bits from its back buffer to its front buffer once
      per symbol. A transfer that emptied the back buffer could leave fewer bits
      in front than the next code needed, with the rest of the input unread. The
      lookup found nothing and the loop took the branch meant for end-of-stream
      padding. The reference's `FastHufDecoder_refill` transfers in a loop until
      the front buffer is full; both transfers here, before a lookup and before
      a run count, now repeat. `DecodeInto` had the same single transfer.
- [x] `DecodeIntoWithBits` returned nil however little it had written. PIZ and
      DWA hand it a pooled buffer and transform all of it, so the unwritten part
      was another chunk's samples. It now returns `ErrHuffmanCorrupted` unless
      the buffer is full, which is rule 4 of docs/CONFORMANCE.md and what the
      reference's `hufDecode` does. This is the half that made the defect
      silent.

Why nothing saw it: a single transfer comes up short only when some code is 18
bits or longer. A model of the refill searched over every sequence of code
lengths finds no failing stream at 17 bits, and the unfixed decoder stops at
exactly the symbol the model names at 18. Every PIZ fixture is a few thousand
samples and its codes are shorter than that.

Held by, each shown to fail with the defect put back (`scripts/mutation/run.py`,
ids `huffman-refill-once`, `huffman-run-count-refill-once` and
`huffman-short-decode-accepted`; the tests that existed survive all three):

- the report's own vector, five 26-bit codes in 17 bytes;
- the shortest stream that fails, 27 codes with an 18-bit maximum;
- long codes and run counts at every bit offset, for code books up to the
  format's 58-bit limit, written from a transcription of
  `hufCanonicalCodeTable` and not by this package's encoder;
- `exr/testdata/conformance/longcodes_half_piz.exr`, a 3072x32 chunk written
  by `oiiotool`, checked against the reference's own SHA-1 of the samples it
  decodes. Without the fix, 294,912 of its 393,216 samples were wrong.

With the fix all 33,554,432 samples of the reported file match the reference.

An independent review of the decoder change found no defect in the two loops or
the new error, and two things beside them:

- [x] `exrcheck` told the PIZ decoder a chunk held width x height x channels
      values. That is right only for HALF channels with no subsampling, and it
      was never noticed because the decoder returned nil without filling its
      buffer. With the short decode now an error, valid scanline files with
      subsampled channels were reported INVALID. `exrcheck` now builds the
      per-channel counts the readers build, and passes a chunk stored raw.
      Reference-written PIZ files with FLOAT or UINT channels, or with raw
      chunks, had been reported INVALID all along and are accepted now
      (`cmd/exrcheck/piz_test.go`, the package's first tests; mutation id
      `exrcheck-piz-full-grid-count`). Over 68 EXR files, the 51 in the
      repository and 17 downloaded reference images, one verdict goes from OK
      to INVALID: `scripts/testdata/tiled_subsampled_invalid.exr`, which the
      reference refuses to open. Four go from INVALID to OK, all of them
      reference-written PIZ files.
- [x] A pooled decoder kept the first entry of its lookup table across `Reset`
      when the last code book had used that entry and no other, so a later
      stream cut inside a long code could decode to the earlier book's symbol
      with no error. It needs a malformed code book first and it predates this
      branch. `Reset` and `ResetWithBounds` now clear the entry (mutation id
      `huffman-reset-keeps-entry-zero`).

The conformance gate did not run on the first push. `ubuntu-latest` is now
ubuntu-26.04, whose GCC 15 does not compile the libultrahdr that the pinned
OpenImageIO builds for itself, so the amd64 job stopped in setup. The amd64 row
is pinned to ubuntu-24.04, as the arm64 row already was. The last run on main
was August 23, 2026, so main has the same failure waiting for its next push.

Measured gaps, recorded rather than omitted:

- No DWA file was found that reaches the defect, though DWAA and DWAB decode
  their AC coefficients through the same function. DWAA and DWAB copies of the
  reported image decode identically before and after.
- Two cases the reference rejects are still accepted here, and whether they
  should be is undecided: bits left over once the buffer is full, and a run
  that would pass the end of the buffer, which is clamped. The review adds four
  of the same kind: a run count of 0 is a no-op, a zero-run in the packed code
  table that passes the last symbol is clamped, the code table is not checked
  for colliding codes, and the PIZ path does not check the bit count against
  the bytes present. In the other direction the decoder is now stricter than
  the reference in one place: a bit count that understates the stream by less
  than a byte decodes in C and is an error here. Before this branch it returned
  nil with the tail unwritten, so nothing that decoded correctly stops.
- `exrcheck` still reports valid files INVALID, before this branch and after
  it, in two families that are not touched here: reference-written tiled files
  with mipmap or ripmap levels, ZIP as well as PIZ, and six of the conformance
  corpus's noise files in RLE, ZIP and ZIPS.
- `exr/testdata/comp_piz.exr`, in the repository since 1.0.0, is not a valid
  file: its chunks are 16 rows where PIZ has 32, and `oiiotool` refuses it.
  The reader returns `ErrHuffmanCorrupted` for it before and after, and the two
  tests that read it log that as a warning.
- `DecodeInto` still returns nil for an empty input and a non-empty buffer. No
  codec calls it.
- The fixture's noise comes from `oiiotool`, and another version may draw it
  differently. Nothing in the generator can tell whether a regenerated file
  still has long codes; the mutation entry is what would.
- The `exrdisplay` branch holds an unreleased section headed 1.4.39 at the top
  of CHANGELOG.md. This release took that number, so that section needs the
  next one when the branch is brought up to main.

## Tiled, mipmapped and ripmapped writing: gated by the reference

### Date: August 19, 2026

Branch: none (worked directly, patch staged against 5e793a5)

`TiledWriter`, `WriteMipmapTiledImage` and `WriteRipmapTiledImage` had never
been read by anything but this library. Following the v1.4.0 pattern — a defect
applied identically to a writer and its reader is invisible to a round trip —
the gate was written before the code was touched: `scripts/tiledgen` writes 24
fixtures plus, for each, the samples and the geometry the file must have, and
`scripts/exrtiledump` (linked against libOpenEXR) reads every level back.

Found on the first run, both fatal to the file, neither visible to the suite:

- [x] The chunk offset table was indexed by write order, not by tile
      coordinate. Any order other than the canonical one produced a file the
      reference refuses outright. `Writer.WriteTileChunkPart` now derives the
      slot from the coordinates; three reverse-order fixtures gate it.
- [x] `Header.Validate` accepted subsampled channels on a tiled header. The
      format forbids them and the reference will not open such a file; the
      library wrote one. Now `ErrTiledSubsampling`, with the illegal file kept
      at `scripts/testdata/tiled_subsampled_invalid.exr` so the gate can confirm
      the reference still rejects it.

Everything else the fixtures reach was already correct and is now held there:
partial edge tiles, a tile larger than the image, a non-zero data window origin,
both rounding modes, seven-level mipmaps and 7x6 ripmaps down to the 1x1 tip,
and `none`/`rle`/`zip`/`zips`/`piz`/`pxr24`/`b44`/`dwaa`/`dwab` over tiles.
456,220 samples compared per run, all 32 tiled checks green.

Measured gaps, recorded rather than omitted:

- The *contents* of a generated mipmap or ripmap level cannot be checked against
  the reference: the format does not specify a downsampling filter, so only the
  container — where those samples land, and how they are encoded — is gated for
  `WriteMipmapTiledImage` and `WriteRipmapTiledImage`.
- Deep tiled files are not covered here; `DeepTiledWriter` remains ungated.

## Deep images: the same class of defect, found the same way

### Date: August 19, 2026

`DeepScanlineWriter` and `DeepTiledWriter` had never been read by anything but
this library. Asking OpenImageIO's `oiiotool` to read one found that **not a
single deep file this library wrote was readable by the reference
implementation**, and not a single deep file the reference wrote was readable by
this library — while `go test ./...` was green, because the writers and the
readers shared every defect.

Gated first, in `scripts/validate.sh` (28 new checks, 44 -> 72), then fixed:

- [x] Deep scanline chunk header 20 bytes instead of 28; deep tile chunk header
      32 instead of 40. Both omitted the trailing `unpackedSizeOfSampleData`,
      without which a reader cannot size its buffer — "Some scanline chunks
      were missing or corrupted".
- [x] Single-part deep tiled files set the tiled bit as well as the deep bit in
      the version field. They are mutually exclusive; the `deeptile` type
      attribute is what marks the file tiled. "Invalid combination of version
      flags".
- [x] Sample data written pixel-major rather than one scanline at a time,
      channel by channel within the scanline.
- [x] Pixel offset table accumulated across the whole chunk or tile rather than
      restarting on each scanline.
- [x] Deep tiles at the right and bottom edge are stored clipped to the data
      window; the reader assumed a full tile.
- [x] The "store the block raw when compressing does not shrink it" rule — the
      one fixed for scanline, tiled and multi-part in v1.4.0 — was never applied
      to the deep paths, in either direction. It is not an optimisation: it is
      how the format says which of the two a block is.
- [x] ZIP and PIZ were offered for deep data. Only NONE, RLE and ZIPS are
      valid; the reference refuses the rest on open (measured for ZIP, PIZ, B44
      and both HTJ2K variants), and the PIZ path was ZIP-compressing while the
      header claimed PIZ. Both writers now return `ErrDeepNotSupported`.

Gated: sample counts (0 to 4 per pixel, including an entirely empty scanline
and an entirely empty tile), every sample value of every channel, channel
structure and tile size, for deep scanline and deep tiled across NONE, RLE and
ZIPS, plus the read direction against deep files the reference itself wrote,
behind a control that confirms `oiiotool` round-trips its own deep output.

Multi-part deep reading is gated too, for part 0 and part 1 of a multi-part
deep scanline and a multi-part deep tiled file the reference wrote — the two
parts carry different sample counts, so a reader that quietly returns part 0
for every part fails. `MultiPartInputFile.DeepScanlineReader` used to refuse
any part but 0; `NewDeepScanlineReaderPart` is new, and the reader now uses the
part's own header and chunk offsets.

Not gated, and still unverified:

- deep mipmap/ripmap levels. `DeepTiledWriter` writes a single level, and
  `DeepTiledReader.tileExtent` does not fold the level size into its clipping,
  so `ReadTileLevel` with a level other than 0 is unmeasured. `oiiotool` will
  not produce a deep mipmapped fixture to gate it against.
- *writing* multi-part deep files. The deep writers here are single-part; what
  `cmd/exrmultipart` assembles from them is outside this gate.

## Codec Interoperability: issue #4 and the defects it uncovered

### Date: August 17, 2026

Branch: `fix/zip-rle-spec-conformance` (open)

Issue #4 reported that float32 scanline reads returned zeros or garbage. The
uncompressed part of the report turned out to be a missing `ScanlineWriter.Close`
in the reporter's code, but chasing it surfaced a much larger problem: **ZIP,
ZIPS, RLE and PIZ were all non-interoperable in both directions**, and the test
suite could not see it because every codec test was symmetric — round-trip, or
one in-repo implementation against another, or a fixture this library generated.

Fixed (details in CHANGELOG):

- [x] ZIP/ZIPS reorder-then-predictor ordering
- [x] Predictor +128/-128 bias (all variants, including the SIMD paths)
- [x] RLE control-byte convention (non-negative = repeat, negative = literal)
- [x] RLE missing reorder + predictor pre-passes
- [x] "Store the chunk raw when it does not shrink" rule, read and write, for
      scanline, tiled and multi-part
- [x] PIZ Huffman run-length pseudo-symbol truncated by a `uint16` table
- [x] PIZ wavelet left-over column/row pivot
- [x] PIZ `wdec14_4` intermediate truncation

Verified: all 15 pixel-type x compression combinations now pass
`oiiotool --diff`, and go-openexr decodes the official ASWF `openexr-images`
corpus bit-exactly.

### Fuzzing

`go test -race ./...` had never passed (a `checkptr` violation in the strided
`Slice` accessors), and the fuzz targets bounded their own input rather than
letting the library's bounds be the thing under test. Both are fixed: the
harness now allocates through `AllocateChannelsLimit` and applies no geometry
guard of its own, so a hostile header reaches the same code a real caller would.

Doing that immediately surfaced a genuine allocation bomb in
`ScanlineReader.readChunkReuse` (2 GB peak from a 900-byte input, now 120 MB).
CI now runs `-race`, which also enables `checkptr`.

Known: `go test -fuzz` at the default 16 workers can still be OOM-killed on a
machine under load, because each worker loads the ~39 MB corpus. That is worker
count times corpus size, not a library allocation; `-parallel=4` runs clean.

### Codec gaps closed (v1.4.0, 2026-08-17)

- [x] B44/B44A FLOAT and UINT passthrough — verified bit-exact against
      reference-written mixed-type files
- [x] DWAA/DWAB static Huffman decode — matches the reference's own readback to
      within one half-ULP across a 48-case read sweep and 96 write cases
- [x] HTJ2K HALF channels — all 65536 half bit patterns survive exactly
      (needed go-jpeg2000 v1.3.0)
- [x] go-jpeg2000 v1.3.0: parallel-encode race, HTJ2K code-block conformance
      (ISO/IEC 15444-1 Table A.18), decoder hardening; CI race job no longer
      skips HTJ2K
- [x] PXR24 write-side coverage added (`exr/pxr24_conformance_test.go`); half and uint bit-exact, float within the derived 24-bit bound
- [x] HTJ2K now has an external oracle, and all six (pixel type x HTJ2K codec)
      combinations are bit-identical to their uncompressed twin when read by
      OpenImageIO/OpenEXR/OpenJPH. `scripts/validate.sh` gates them exactly as
      it gates zip or piz. **This requires go-jpeg2000 newer than v1.3.0**; see
      the dependency note below.
- [x] `opj_decompress` now recovers coefficients correctly; go-jpeg2000 v1.4.0 fixed the MQ context initialisation and the DWT pass order

### Dependency: HTJ2K needs go-jpeg2000 newer than v1.3.0

`go.mod` pins `github.com/mrjoshuak/go-jpeg2000 v1.3.0`, and at that version
none of the six HTJ2K rows can pass, for two reasons both measured against
OpenJPH:

- v1.3.0's `EncodeHalf` and `EncodeFloat` ignore `Options.HighThroughput`, so
  Rsiz bit 14 is never set and OpenJPH stops at "Rsiz bit 14 is not set (this
  is not a JPH file)" (`ojph_params.cpp:867`).
- v1.3.0 writes the NLT segment with a one-byte Cnlt and Lnlt = 5. ISO/IEC
  15444-2 A.3.10 makes Cnlt sixteen bits and Lnlt 6; OpenJPH rejects anything
  else with "Unsupported NLT type" (`ojph_params.cpp:2256`).

Both are fixed in go-jpeg2000 after v1.3.0. `scripts/validate.sh` excuses the
six rows *only* when the resolved module is exactly v1.3.0 with no replacement;
with any other version, or with a local replace directive, it gates them like
every other row. It runs the same bit-identical diff either way, so an excused
row that starts passing is reported as a closed gap.

`compression.TestHTJ2KExtractPackets` and `TestHTJ2KBuildPacketIndex` also fail
at v1.3.0 (they assert Rsiz bit 14 and that packet payloads lie inside the tile
body, neither of which holds for v1.3.0's private packet container). Bumping the
dependency is what closes them.

### Test integrity work

- [x] Conformance corpus with external ground truth (`exr/testdata/conformance/`)
- [x] Exact-value tests against the ASWF `openexr-images` corpus
- [x] Spec-anchored predictor, byte-reorder and wavelet tests
- [x] Repeatable mutation harness (`scripts/mutation/run.py`, driven by
      `scripts/mutation/mutations.json`). It applies one deliberate defect at a
      time, runs the tests that claim to cover it, records whether they failed,
      and restores the sources; `--verify-clean` proves the run left the tree
      exactly as it found it. Every mutation carries the specification clause
      the correct value comes from.
- [x] 17 mutations measured across ZIP, PIZ, B44, DWA, HTJ2K, huffman and half.
      Nine survived the suite as it stood: the wavelet's A_OFFSET, the packed
      code-length table's short zero-run code, canonical code assignment order,
      B44's 0x20 difference bias, both halves of the float32 -> half tie rule,
      DWA's truncated-pi DCT constants, one JPEG quantisation table entry, and
      the direction of the HTJ2K channel map. Each is now killed by a
      spec-anchored test: `compression/{piz,huffman,b44,dwa,htj2k}_spec_vectors_test.go`
      and `half/round_spec_test.go`, plus tie cases added to
      `half.TestRoundToNearestEven`, whose table previously held only exactly
      representable values.
- [ ] Remaining backlog: the audit's 125 candidate false-assurance tests are
      not all retired. `TestPIZHuffmanRLEDecodeFromCppData` skips unless
      `/tmp/test_fill_piz.exr` exists, so it has asserted nothing since that
      file was last written; the C++ fixture needs to move into the repository.
- [x] **HTJ2K silently dropped every pixel of a multi-channel HALF or UINT
      image.** `exrImage.At` returned `color.Gray16{Y: 0}` unless the part had
      exactly one channel, so that is what the JPEG 2000 encoder was handed:
      a four-channel 71x40 HALF chunk produced a 144-byte codestream declaring
      three 8-bit components, all zero. `compression/htj2k.go` no longer uses
      the `image.Image` view at all. HALF goes through `jpeg2000.EncodeHalf`
      as 16-bit signed components, and FLOAT and UINT through
      `jpeg2000.EncodeFloat` as 32-bit signed components, in both cases as the
      raw sample bit patterns with the NLT Type 3 point transform — which is
      what the reference codec hands OpenJPH (`internal_ht.cpp`).
- [x] `extractPixelData` (integer HTJ2K path) inverted the chunk's channel map
      while the FLOAT path used it directly. Both directions now use it in the
      one direction the reference defines (codestream component i carries EXR
      channel map[i]), and `extractPixelData` is gone.
- [x] **HTJ2K read the packed chunk as pixel-interleaved.** OpenEXR packs a
      chunk one scanline at a time, and within a scanline one whole channel row
      at a time in name-sorted order (the reference calls each channel's
      position in a line its `raster_line_offset`). Reading it pixel-interleaved
      transposes every sample, and no round trip can see it because the same
      transposition is applied on the way back out.
      `TestHTJ2KFloatComponentOrderFollowsChannelMap` built its fixture the same
      wrong way and so agreed with the defect; its fixture is now packed the way
      OpenEXR packs one.
- [x] **htj2k32 wrote 256-scanline chunks.** `Compression.ScanlinesPerChunk`
      returned 256 for both HTJ2K codecs. The 256 and 32 in the codec names are
      the scanline grouping, not the code-block size: OpenEXR's own compression
      table gives htj2k256 numScanlines 256 and htj2k32 numScanlines 32
      (`ImfCompression.cpp`), and both use 128x32 code-blocks
      (`cod.set_block_dims(128, 32)` in `internal_ht.cpp`). A 40-line htj2k32
      file was written as one chunk instead of two.
- [x] **The manifest declared HTJ2K lossy for HALF and FLOAT.** OpenEXR marks
      htj2k256 and htj2k32 `lossy = false` for every pixel type; the codestream
      is a reversible 5/3 wavelet over raw sample bit patterns. All six rows are
      now declared exact and held to bit-identity, with no tolerance.
- [ ] `exr.TestHTJ2K_NotSupported` and `TestCompliance_Summary` still state
      that HTJ2K is unsupported and assert nothing at all; they log.
- [ ] `TiledWriter`/`MultiPartOutputFile` `PIZChannel` construction omits the
      XSampling/YSampling divides that the scanline path performs (latent;
      only bites subsampled channels).
- [ ] `ScanlineWriter` produces a truncated file if `Close` is never called,
      silently. This is what made issue #4 look like a read bug.

## OSS Release: v0.1.0 Preparation

### Date: January 10, 2026

### Completed

- [x] Repository restructured (moved source from `go/` to root)
- [x] New git repository initialized with clean history
- [x] Comprehensive `.gitignore` created
- [x] `LICENSE` and `NOTICE` updated for 2024-2025
- [x] `README.md` updated with correct paths
- [x] `CONTRIBUTING.md` created with contribution guidelines
- [x] `SECURITY.md` created with vulnerability reporting policy
- [x] Godoc comments audited and improved
- [x] All tests passing (including race detection)
- [x] Initial commit created

### Code Quality Fixes Applied

**Critical/High Severity:**

- Removed unrestricted file path operations
- Added size limits for headers and chunks to prevent DoS
- Implemented proper parallel worker cleanup
- Added context cancellation support
- Fixed error handling in deferred functions

**Medium Severity:**

- Replaced unchecked type assertions with comma-ok idiom
- Fixed unsafe string conversions to proper byte slices
- Added validation for header fields
- Capped worker counts at reasonable maximums

**Low Severity:**

- Added package-level constants for magic numbers
- Created sentinel errors for better error handling
- Added godoc comments to internal functions

---

## Previous Work: B44 SIMD Optimization

### Status: In Progress

**Goal:** Implement high-performance SIMD optimizations for B44 compression across all major instruction sets.

### Completed Tasks

- [x] Fixed GrainSize parallelization bug (was preventing parallel compression)
  - Changed default from GrainSize=4 to GrainSize=1
  - Resulted in 5-7x speedup for PIZ, B44, DWAA compression

- [x] Created ARM64 NEON assembly for B44 (`compression/b44_arm64.s`)
  - `toOrderedSIMD` - Sign-magnitude to ordered conversion
  - `findMaxSIMD` - Horizontal maximum reduction
  - `fromOrderedSIMD` - Inverse conversion

- [x] Updated `b44_arm64.go` with assembly declarations
- [x] Tested ARM64 NEON implementation (all tests pass)
- [x] Created B44 SIMD correctness tests (`b44_simd_test.go`)

### ARM64 NEON SIMD Benchmark Results (Apple M3 Max)

| Function          | Time/op | Values | Per-Value |
| ----------------- | ------- | ------ | --------- |
| `toOrderedSIMD`   | 2.3 ns  | 16     | 0.14 ns   |
| `findMaxSIMD`     | 0.88 ns | 16     | 0.05 ns   |
| `fromOrderedSIMD` | 1.4 ns  | 16     | 0.09 ns   |

### B44 Performance Comparison (Flowers.exr, Half-Precision)

| Metric     | Go     | C++    | Ratio       |
| ---------- | ------ | ------ | ----------- |
| B44 Write  | 1.35ms | 0.34ms | 3.9x slower |
| B44A Write | 1.40ms | 0.35ms | 4.0x slower |

_Improvement from ~6x to ~4x slower with SIMD functions. Further gains require vectorizing the inner pack loop._

### Windows AMD64 Benchmark Results (AMD Ryzen 9 3950X)

| Benchmark     | Time/op | Throughput |
| ------------- | ------- | ---------- |
| PackB44       | 300 ns  | -          |
| B44Compress   | 158 µs  | 156 MB/s   |
| B44Decompress | 60 µs   | 410 MB/s   |

### Cross-Platform Comparison (64x64 3-channel image)

| Platform        | Compress          | Decompress       |
| --------------- | ----------------- | ---------------- |
| ARM64 (M3 Max)  | 68 µs (358 MB/s)  | 28 µs (877 MB/s) |
| AMD64 (Ryzen 9) | 158 µs (156 MB/s) | 60 µs (410 MB/s) |

_ARM64 is ~2.3x faster than AMD64, likely due to Apple Silicon's unified memory and newer architecture._

### Completed

- [x] AMD64 SSE2 implementation (already existed)
- [x] Windows/AMD64 testing - All B44/SIMD tests pass
- [x] Cross-platform benchmarks

### Inner Loop Vectorization - SSE2 Success

Successfully implemented SSE2 vectorized `shiftRoundSIMD` for AMD64 using `PSRLW xmm, xmm` for runtime uniform shifts.

**Key insight:** While the shift amount varies per block (runtime variable), it's uniform across all 16 values within a block. SSE2's `PSRLW` instruction supports shifting by a value in another XMM register, which Go's AMD64 assembler does support.

**Files created:**

- `compression/b44_pack_amd64.s` - SSE2 assembly implementation

**Results:**

| Platform              | Before            | After             | Improvement    |
| --------------------- | ----------------- | ----------------- | -------------- |
| AMD64 (Ryzen 9 3950X) | 158 µs (156 MB/s) | 122 µs (202 MB/s) | **23% faster** |
| ARM64 (Apple M3 Max)  | 68 µs (358 MB/s)  | 74 µs (330 MB/s)  | ~10% slower\*  |

\*ARM64 uses unrolled pure Go since Go's assembler doesn't expose NEON USHL with register shifts.

**Technical notes:**

1. AMD64 SSE2 `PSRLW xmm, xmm` works with shift count from low 64 bits of second register
2. ARM64 NEON `USHL` requires register shifts but Go's assembler doesn't expose it
3. Unrolled scalar code on ARM64 nearly matches original inlined performance

### Notes

- HTJ2K dependency requires local go-jpeg2000 module (excluded for Windows testing)
- Interleave tests have an unrelated issue on Windows (not B44-related)

---

## Recent Session: Performance Benchmarking & Fixes

### Date: January 2026

### Key Findings

1. **GrainSize Bug:** Parallelization was disabled for complex compressions
   - PIZ (23 chunks) < GrainSize \* NumCPU (32) → ran sequentially
   - Fixed by changing GrainSize from 2/4 to 1

2. **Performance After Fix:**

| Compression | Go Write | C++ Write | Ratio                 |
| ----------- | -------- | --------- | --------------------- |
| none        | 0.53ms   | 1.93ms    | **0.27x** (Go faster) |
| rle         | 2.11ms   | 2.23ms    | **0.95x** (Go faster) |
| zips        | 6.93ms   | 3.47ms    | 2.00x                 |
| zip         | 5.32ms   | 2.38ms    | 2.24x                 |
| piz         | 7.45ms   | 2.26ms    | 3.30x                 |
| pxr24       | 3.44ms   | 2.35ms    | 1.46x                 |
| b44         | 1.92ms   | 0.33ms    | 5.84x                 |
| b44a        | 1.27ms   | 0.34ms    | 3.71x                 |
| dwaa        | 4.57ms   | 3.41ms    | **1.34x**             |
| dwab        | 31.47ms  | 7.56ms    | 4.16x                 |

### Files Modified

- `exr/parallel.go` - Changed default GrainSize
- `cmd/exrmetrics/main.go` - Updated GrainSize setting

---

## Prior Work: Determinism Support

### Branch: `feature/determinism-support`

### Features Implemented

1. **Header Attribute Ordering**
   - Attributes serialized in alphabetical order
   - `Header.Attributes()` returns sorted slice

2. **Compression Level Detection**
   - `DetectZlibFLevel()` extracts FLEVEL from zlib headers
   - `ZIPCompressLevel()` allows configurable compression
   - Headers preserve detected FLEVEL for round-trip

3. **ID Manifest Determinism**
   - Manifest entries sorted by ID before encoding
   - Cryptomatte JSON keys in alphabetical order

### Documentation

- `docs/DETERMINISTIC_ROUNDTRIP.md` - API reference
- `upstream/ASWF/proposal/DETERMINISM_IMPROVEMENTS.md` - C++ proposal

---

## Optimization Reference

See `docs/B44_SIMD_OPTIMIZATION.md` for detailed B44 optimization plan.
