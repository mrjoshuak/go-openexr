# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.4.40] - 2026-12-27

Follows 1.4.39. Going through what that fix left untouched found two defects
that returned wrong pixels with no error. Both are older than 1.4.39.

### Upgrading
- **A PIZ file with a vertically subsampled channel, written by v1.4.16 to
  v1.4.39, is wrong on disk.** Those versions read their own such files back
  correctly, because the reader and the writer made the same mistake in
  opposite directions. Every other reader gets wrong pixels from them, and from
  this release so does this one, with no error: nothing in the file says which
  kind it is. To recover one, read it with v1.4.39 or earlier and write it
  again, with any compression. It takes a channel with ySampling above 1 and
  PIZ together. `YCOutputFile` writes ZIP unless told otherwise, and ZIP was
  never affected.
- **HTJ2K files that used to read wrongly now return an error** that wraps
  `compression.ErrHTJ2KUnsupported`. See the two entries under Fixed.
- **Three kinds of damaged Huffman block that used to return pixels now return
  an error**, in PIZ and DWA chunks: a run that passes the end of the output,
  a code table whose zero run passes the last symbol, and code lengths that
  are not a prefix code. The reference refuses the first two as well, and no
  encoder that builds its code book from a Huffman tree writes the third.

### Fixed
- **PIZ was wrong whenever a channel had ySampling above 1, reading and
  writing.** A channel sampled every second row has a row in a chunk only where
  y is a multiple of 2. PIZ compresses a chunk one channel at a time, so the
  rows are regrouped on the way in and out, and both helpers regrouped them as
  if every channel had a row on every scanline. The size they worked out was
  then wrong, and they returned the data as it stood. On `Flowers.exr`
  rewritten as PIZ by the reference, **796,051 of 863,184 samples** read wrong,
  and the reference read the same number wrong from the PIZ file written here.
  Both are 0 now, and ZIP through the same comparison was 0 throughout.

  Reads were wrong in every release tested, back to v1.0.7. Before v1.4.16 the
  reference refused the files this library wrote; from v1.4.16 it accepted and
  misread them.
- **HTJ2K files written by OpenEXR 3.5 read as wrong pixels.** OpenEXR 3.5
  divides each tile into one tile-part per resolution, and go-jpeg2000 before
  1.6.0 decodes only the first, so a chunk came back as a blurred image of the
  right size: 17,020 of 22,720 samples wrong in two 71x40 test files. Such a
  chunk is refused until this module can move to go-jpeg2000 1.6.0. A chunk of
  one constant color loses nothing in its later tile-parts and still reads.
  HALF and FLOAT files from OpenEXR 3.4, which does not divide tiles, read
  exactly, as before.
- **A UINT channel in an HTJ2K file the reference wrote read as the bits of a
  float.** 429497 came back as 1221703456. OpenEXR stores UINT channels as
  plain unsigned integers, and go-jpeg2000 cannot return integers that wide, so
  the chunk is refused. UINT files written by this library store the channel
  another way and read back exactly, as before.
- **A Huffman run that passed the end of the output was cut short** and the
  block returned as complete. Both of the reference's decoders refuse it. It is
  `ErrHuffmanOverflow` now, which nothing returned before.
- **A Huffman code table whose zero run passed the last symbol was cut short.**
  Both of the reference's decoders refuse it.
- **Code lengths that are not a prefix code were accepted.** The reference's
  two decoders disagree about them and return different symbols where both
  accept. No encoder that builds its book from a Huffman tree writes one.
- **`PIZDecompress` and `PIZDecompressBytes` did not check the bit count
  against the bytes present**, and returned nil for a block that claimed more
  bits than it had. They decode through the same function as the readers now.
  For a block whose symbol range is out of bounds they return
  `ErrHuffmanCorrupted` where they returned `ErrPIZCorrupted`.
- **`DecodeInto` returned nil for no input and a non-empty buffer.**
- **A Huffman code that ends a few bits past the declared bit count, inside
  the last byte, is read again.** 1.4.39 made every such block an error. The
  reference reads them.
- **`exrcheck` reported valid files INVALID**: tiled files with mipmap or
  ripmap levels, whose sizes it rounded up whatever the header said, and files
  with a chunk stored raw under RLE, ZIP or ZIPS. It also did not know the two
  HTJ2K compressions. It takes a chunk's size from the header now, by the same
  rule the readers use.

### Added
- `compression.ErrHTJ2KUnsupported`: HTJ2K data that is valid, that the
  reference reads, and that this package cannot decode. The two refusals above
  wrap it, and so do the two that already existed, for HALF channels mixed
  with FLOAT or UINT and for subsampled channels. Their messages are unchanged
  after the prefix.

### Changed
- A PIZ chunk that decodes to a size its channel list does not call for is
  `ErrInvalidChunkSize`. It used to be passed on unrearranged.
- `exrutil.ValidateFile` is documented as what it is: it opens the file and
  checks the first part's header, and does not decode pixels. Its behavior is
  unchanged.
- The README says its compression list runs through OpenEXR 3.4. OpenEXR 3.5
  adds LJ2K and ZSTD, which this library does not read or write; reading a
  file that uses one returns an error.

### Gate
- **Reading HTJ2K is gated against the reference for the first time.** The
  README said no reference-written HTJ2K file could exist. `exrmetrics` writes
  them, and the gate now has it write half, float and uint at both block sizes.
  Each must read exactly or be refused as unsupported, and a refusal passes
  only for a UINT channel or a divided tile.
- **The subsampled section could not fail for PIZ.** Its 16x16 images made a
  chunk too small to shrink, so it was stored raw and the codec never ran. It
  now covers six codecs at 2x1, 1x2, 2x2 and 2x3 and fails if any chunk is
  stored raw.
- **libOpenEXR 3.4.0 misreads a subsampled channel when a chunk starts between
  two of its rows**, and the gate's new 2x3 cases found it. Read in one call,
  3.4.0 puts those rows one line too early: 540 of the 3360 samples of a ZIP
  file written here, and the same 540 of a ZIP file its own `exrmetrics`
  wrote. It takes a ySampling that does not divide the chunk height, such as
  3, and a compression with several scanlines to a chunk. The line at fault,
  in `generic_unpack`, is in the source from 3.3.0 to 3.4.13, and 3.4.14 and
  3.5.0 replace it. The files are right, and this library reads them as 3.5.5
  does. The gate reads these cases a line at a time, which 3.4.0 places
  correctly, and reports what the whole read does.
- **`gap` was called in twenty places in `scripts/validate.sh` and defined
  nowhere.** A missing reference tool dropped its check from the run and from
  the summary, under `STRICT` too. It counts as a skip now.
- `comp_rle.exr`, `comp_piz.exr` and `tiled.exr` under `exr/testdata/` were
  written by an early version of this library and were not valid files. The
  reference refuses two and reads the third as noise. They are replaced by
  files the reference's tools wrote, and every file in that directory is held
  to what the reference decodes from it.
- New reference-written fixtures: six PIZ files with subsampled channels,
  eight tiled files with mipmap and ripmap levels in both rounding modes, and
  four HTJ2K files.
- `scripts/hufref` compiles the reference's `internal_huf.c` and runs every
  Huffman test vector through both of its decoders, so each verdict the tests
  record was run and not read off the source.
- Twenty-six mutations put these defects back one at a time, or undo a
  reading the release decided on. The tests that existed survive each and the
  new ones kill it.

### Note
- Bits declared after a Huffman block's last value are still not read, and
  the block is returned with every value it was asked for. The reference's
  slow decoder refuses such a block. Its fast one, which x86-64 and macOS
  builds use for a block of more than 128 bits, reads it when a few tens of
  bits are left over and refuses it when there are more. Tests now hold this
  in place against both decoders' verdicts.
- The HTJ2K result, exact or refused, is measured for files OpenEXR 3.4 and
  3.5 wrote. go-jpeg2000 before 1.6.0 reads some JPEG 2000 features that
  OpenEXR's writer does not use as wrong samples with no error. A file from
  another writer that uses one is not caught here.
- B44 and B44A still refuse a channel with ySampling above 1, which the
  reference reads.

## [1.4.39] - 2026-12-27

Fixes [#8](https://github.com/mrjoshuak/go-openexr/issues/8). A PIZ or DWA
chunk whose Huffman codes run to 18 bits or more could decode short and return
no error.

### Fixed
- **PIZ and DWA could decode a chunk short, with no error.** The Huffman
  decoder moved bits from its back buffer to its front buffer once per symbol.
  A transfer that emptied the back buffer could leave fewer bits in front than
  the next code needed while input was still unread. The lookup failed, the
  loop took the branch meant for end-of-stream padding, and the decoder
  returned nil with the rest of a pooled buffer unwritten. On the reported
  file, a 4096x2048 PIZ HDRI, 28 of 64 chunks came back as horizontal bands:
  **11,009,892 of 33,554,432 samples** differed from an uncompressed copy
  written by `oiiotool`. All of them match now.

  The transfer repeats until a whole code is in front, as
  `FastHufDecoder_refill` does in the reference, in `DecodeInto`, in
  `DecodeIntoWithBits`, and before a run count. The report came with the
  diagnosis, a failing test and the change to the two loop conditions, and all
  three were right.

  It takes a code of at least 18 bits. A model of the refill finds no failing
  stream at 17, and every PIZ fixture was a few thousand samples with codes
  shorter than that, which is why `go test ./...` was green throughout.
- **A Huffman block that decodes short is an error.** `DecodeIntoWithBits`
  returned nil however little it had written, which is what made the defect
  above silent. It now returns `ErrHuffmanCorrupted` unless it filled the
  buffer, as rule 4 of docs/CONFORMANCE.md requires.

  This reaches callers of the exported `PIZDecompress` and
  `PIZDecompressBytes` that pass a larger value count than the chunk holds,
  which is what width x height x channels is for subsampled channels. They used
  to get nil and a partly unwritten buffer, and now get the error.
  `PIZDecompressBytesChannels` takes the count per channel.
- **`exrcheck` reported valid PIZ files INVALID.** It was one of those callers.
  The count it passed is right only for HALF channels with no subsampling, so
  reference-written files with FLOAT or UINT channels, or with a chunk stored
  raw, were reported INVALID. It now builds the per-channel counts the readers
  build. `cmd/exrcheck` has its first tests.
- **A reused Huffman decoder could keep one entry of its last code book.**
  `Reset` cleared the lookup table up to the highest entry the last book had
  used, and skipped the loop when that entry was 0. After a malformed book
  whose one short code was 14 zero bits, a later stream cut inside a long code
  could decode to the earlier book's symbol with no error.

### Gate
- `exr/testdata/conformance/longcodes_half_piz.exr`, a 3072x32 PIZ chunk
  written by `oiiotool` with codes long enough to reach the defect, checked
  against the reference's own SHA-1 of the samples it decodes. Without the fix
  294,912 of its 393,216 samples were wrong.
- Five mutations put the defects above back one at a time
  (`huffman-refill-once`, `huffman-run-count-refill-once`,
  `huffman-short-decode-accepted`, `huffman-reset-keeps-entry-zero`,
  `exrcheck-piz-full-grid-count`). The tests that existed survive all of them,
  and the new ones kill each.
- The amd64 gate job runs on ubuntu-24.04, as the arm64 job already did. The
  pinned OpenImageIO does not build under the GCC 15 of ubuntu-26.04, so on
  `ubuntu-latest` the job stopped in setup and the gate never ran.

### Note
- Two cases the reference rejects are still accepted: bits left over once the
  output is full, and a run that would pass the end of the output, which is
  clamped. PROGRESS.md lists these and four more of the same kind.

## [1.4.38] - 2026-08-23

### Added
- **A faster Adler-32, and a ZIP inflate path that can use it.** Profiled at one
  core, a ZIP read spent **33% of its time in `hash/adler32`** against 43% in
  the predictor and only 14% in the actual inflate. The checksum sits inside the
  zlib wrapper where it cannot be reached, so `ZIPDecompressTo` now inflates the
  deflate payload directly and verifies the trailer itself.

  `adler32Fast` runs at **4,851 MB/s against the standard library's 3,466**, by
  giving the processor four independent accumulator chains instead of one. The
  weights needed to reassemble those lanes are the part worth care: the first
  version produced a checksum that was fast, stable, internally consistent and
  **wrong**, and only comparison against the standard library caught it. The
  derivation is written out in the source, and the test checks 219 cases
  including zeros, 0xFF runs, random data and both sides of the 5552-byte block
  boundary.

  Measured effect on reads: **3,147,117 to 2,820,241 ns at one core** and
  403,259 to 372,734 at sixteen.

  The path is conservative. It handles only the stream OpenEXR writes — deflate
  method, 32 KiB window, no preset dictionary, valid header check — and anything
  else falls through to the zlib wrapper rather than meeting a second, less
  tested parser of the same format. Mutation 65 removes the checksum comparison,
  which is the cheapest possible way to make this "faster" while turning a
  corruption detector into nothing; the pre-existing round trip survives that
  and only the new test kills it, on a stream whose payload is intact and whose
  trailer is wrong.

### Fixed
- **The write path allocated a buffer per chunk on both its paths.** The chunk
  encode buffer and the ZIP scratch buffer now come from the same pool the read
  path uses, released after `WriteChunk` consumes them — not before, because
  `storeUncompressed` may hand the encode buffer back as the payload.
  **7,215,852 to 140,859 B/op at one core**, and 9,241,425 to 4,348,807 at
  sixteen once the parallel writer released as well.

- **The write benchmark grew its own destination inside the timed loop**, from
  1 KiB to two megabytes by doubling, every iteration. It reuses the buffer
  now, which is what let the profile show the library rather than the harness.

### Note
- A mutation covering the write path's release ordering was written and
  **deleted**: it could not be killed at either image size or under the race
  detector, unlike the read path's equivalent, which dies immediately. The
  likeliest reason is that `sync.Pool`'s own synchronisation gives the detector
  a happens-before edge while the write window is too short to lose. The
  ordering is still correct and still documented; what is not claimed is that a
  test proves it.

### Gate
- 278 checks, 0 failures, 0 skipped. 65 mutations, 0 mismatches.

## [1.4.37] - 2026-08-23

### Fixed
- **The sequential read path never released its pooled buffers.** v1.4.35
  pooled the decompression destination but only the parallel path returned
  buffers to the pool, and the sequential path is what runs at one core or on a
  part with few chunks. Measured at GOMAXPROCS=1: **6,293,831 B/op to 2,369**.
  Time barely moved — 5.41 ms to 5.28 — which says allocation was never the
  single-core bottleneck, only the multi-core one.

- **`scripts/exrbench` charged Go for work the reference was not charged for.**
  It allocated the destination frame buffer inside the timed region while the
  C++ tool allocates its vectors before its clock starts, and it opened with
  `exr.OpenFile`, which does not memory-map, so every chunk cost a `pread` and
  forced the defensive copy the non-mmap path requires. With both corrected —
  destination hoisted, `OpenFileMmap` — the ZIP read went from 5.938 ms to
  0.904 ms. The gap that number had been reporting was file access, not decode.

### Measured
- With both sides timed on identical work, at matched thread counts, this
  library is **slower than libOpenEXR in every cell**: reads 2.5x to 3.6x,
  writes 1.1x to 2.7x, on both a 37:1 compressible fixture and an
  incompressible one. Earlier entries quoted a read advantage; that came from
  comparing this library on 16 threads against the reference on one, and is
  withdrawn.

  Scaling is not the deficit. Ours goes 6.48 ms to 0.87 across 1 to 16 threads,
  7.4x; the reference goes 1.80 to 0.35, 5.2x. Per-core throughput is the whole
  gap.

- Profiled at one core with the allocation removed, a ZIP read is **33%
  `hash/adler32`, 43% predictor reconstruction, and only 14% actual inflate**.
  Go's adler32 measures 3.58 GB/s standalone, which accounts for its share
  exactly. Those two are where any further read speed has to come from.

### Note
- A mutation covering the sequential path's buffer-provenance flag was written
  and **deleted**: it could not be killed. No arrangement was found where
  omitting the flag corrupts anything, because `getChunkOut` reallocates when
  the pooled buffer is too small. The flag stays as hygiene; the mutation did
  not, because a manifest entry whose expectation does not hold is worse than
  no entry.

### Gate
- 278 checks, 0 failures, 0 skipped. 64 mutations, 0 mismatches.

## [1.4.36] - 2026-08-23

### Fixed
- **The read benchmarks measured themselves.** `benchmarkReadImage` opened the
  file and allocated the caller's destination frame buffer inside its timed
  loop, so every `BenchmarkRead_*` reported mostly harness. Measured with a
  floor benchmark that does that setup and no read at all: **3,479,521 B/op and
  201,710 ns/op of the 4,619,786 and 722,941 attributed to the "read"** — three
  quarters of the allocation and a quarter of the time.

  That is not a cosmetic complaint. The mismeasurement produced a scaling figure
  of 1.8x for a path that scales 7.5x, and that figure was published in v1.4.25
  as "reads are single-threaded" — a claim about the library drawn from a
  property of its benchmark. Under-2MB was also arithmetically unreachable on
  that instrument whatever the library did, since the floor alone is 3.4 MB.

  The setup now happens once, outside the timer. What is timed is one frame's
  read into a destination the caller already owns, which is what the name says
  and what a caller reading a sequence does. On the same benchmark:
  **7,660,142 B/op to 100,336, and 1 to 16 cores now 3,147,117 to 421,258 ns —
  7.47x.** Numbers from before this change are not comparable with numbers
  after it.

### Added
- `BenchmarkReadHarnessFloor`, which performs the setup and no read, so the
  share of any read benchmark that belongs to the harness stays a number rather
  than an argument. It is what established that the old target was impossible.

### Gate
- 278 checks, 0 failures, 0 skipped. 66 mutations, 0 mismatches.

## [1.4.35] - 2026-08-23

### Fixed
- **The read path allocated a decompression destination for every chunk.**
  `decompressChunk` returned a freshly allocated buffer on every codec path, so
  a 1024x1024 three-channel half ZIP read allocated 6.8 MB — 98% of the read's
  allocations, and the GC page churn behind 21% of its CPU profile. The
  destination now comes from a pool with an explicit release after the decode
  that reads from it: **6,842,306 bytes per read to 124,182, and 1,000,517 ns
  to 709,040.**

  The release ordering is guarded by mutation 66, and it is killed only under
  `-race`. `Put` does not invalidate the slice, so releasing before the decode
  is a real data race that a plain run usually wins and reports nothing —
  measured, the same test survived the mutation without `-race` and killed it
  with. The harness gained per-test race support for that reason.

### Corrected
- **v1.4.25 said reads are single-threaded. They are not**, and never were:
  `ParallelForWithError` spawns one goroutine per worker, each taking a
  contiguous run of chunks. The claim came from a 1.8x scaling figure produced
  by an instrument that measured setup — both `scripts/exrbench` and
  `BenchmarkRead_ZIP_Half` open the file and allocate the caller's frame buffer
  inside the timed region, and that allocation is 6 MB against a parallel
  decode of about 900 microseconds.

  Timing `ReadPixels` alone against a caller-owned destination, reads scale
  **7.75x** across 16 cores (5,377,187 ns at 1, 694,177 at 16). The remaining
  gap to libOpenEXR is per-core throughput, roughly 3x at one thread, which is
  separate work.

- Two of the three suspected causes were wrong and are retracted. The per-chunk
  defensive copy is not waste — removing it yields "compression: corrupted ZIP
  data", because the non-mmap path returns one reusable buffer, and it is 0.91%
  of allocations. Per-chunk goroutine dispatch is not the cost — coordinating
  64 chunks measures 3.7 microseconds against a 716 microsecond read, 0.52%.

### Added
- `BenchmarkReadPixelsOnly`, which times `ReadPixels` and nothing else, and a
  gate line bounding the read's allocation. A benchmark whose timed region
  includes the caller's buffer allocation measures malloc.

### Gate
- 278 checks, 0 failures, 0 skipped. 66 mutations, 0 mismatches.

## [1.4.34] - 2026-08-22

### Fixed
- **The mutation harness aborted on the arm64 CI runner**, calling a test it
  could not execute a test that does not exist. Mutation 56 pins its tests to
  `GOARCH=amd64`, because the defect it applies lives in amd64 assembly that no
  other architecture compiles. On a Linux arm64 host `go test` builds that
  binary and cannot run it, so no test name is ever reported — which is exactly
  what a missing test looks like, and v1.4.26's notfound-is-an-error check
  stopped the run.

  This machine has an emulator and the amd64 runner is native, so the case
  could only appear on the third configuration.

  The distinction is drawn from a guarantee rather than from matching an error
  string, since the string could not be observed from here: every test name in
  the manifest is verified against the source before any mutation is applied,
  so a name that reports notfound at run time under a foreign GOARCH cannot be
  a missing test. It is reported as an `ARCH` line naming the job that does run
  it, not skipped silently — a mutation quietly skipped everywhere verifies
  nothing, which was the whole point of v1.4.26.

### Gate
- 277 checks, 0 failures, 0 skipped. 65 mutations, 0 mismatches.

## [1.4.33] - 2026-08-22

### Added
- **The ID manifest is decoded**, closing the last entry of the parity audit's
  missing-features list. A renderer writes an ID channel so a compositor can
  select an object downstream without re-rendering; the manifest is the table
  that says what the numbers mean, and until now a reference-written one
  survived a round trip here untouched and unread.

  The format is undocumented, so it was decoded from a file the reference wrote
  and every field checked against `exrmanifest`'s printed output for that file:
  an 8-byte uncompressed size, zlib, then a version, a prefix-compressed string
  table, three integers, and a group per set of channels sharing a table. The
  strings are stored sorted so each is a shared-prefix length plus a remainder,
  and **the IDs are deltas from the preceding entry** — which is why the table
  is sorted at all. `cmd/exrmanifest` prints the decoded table now rather than
  a hex dump, and still shows the raw bytes for a manifest it cannot read.

  Two things make that trustworthy rather than merely plausible, because a
  misread of an undocumented format usually yields values that look fine. The
  parse must land exactly on the last byte of the inflated body, which a field
  of the wrong width will not do. And the gate compares against the reference
  tool's output including the **last** row: delta encoding means a decoder
  reading the IDs as absolute values is correct on row one and wrong on every
  row after. Mutation 65 does exactly that and only that comparison kills it.

  Two single-byte fields are carried without being named — they take one value
  each in the only file available to read, so naming them would be a guess in an
  exported field.

### Not done, and why
- **Writing a manifest.** Reading is the half that matters for interoperability.
  Writing would mean emitting a format whose two unnamed fields cannot be set
  from anything but a file that was read, and a format guess does not belong in
  a writer. Same principle as the RGN reconstruction in the sibling repository.

### Gate
- 277 checks, 0 failures, 0 skipped. 65 mutations, 0 mismatches.

## [1.4.32] - 2026-08-22

### Changed
- **`cmd/exrmanifest` takes several files**, as the reference does, and its
  single-file output is now byte-identical to the reference's including the
  "no manifest found" wording.

  Its multi-file output deliberately is not. Checking what the reference
  actually does — rather than assuming — turned up that it prints no filename
  at all, even when given several files, so its own multi-file output cannot
  say which result belongs to which file. Ours prints a path header there. That
  is the only intentional divergence in these tools, and the gate asserts both
  halves of it: byte parity for one file, disambiguation for several. If the
  reference ever starts disambiguating, that check is what notices.

  It also matches the reference's abort-on-first-unreadable-file behaviour,
  including the exit code and the point at which it stops.

### Fixed
- The `exrmakepreview` doc comments still said the preview was box-downsampled,
  which stopped being true in v1.4.31 when the sampling grid changed to match
  the reference. Both occurrences corrected, with the reason recorded: point
  sampling produces a worse thumbnail than a box filter and is what the tool
  this command is named after does.

### Gate
- 277 checks, 0 failures, 0 skipped.

## [1.4.31] - 2026-08-22

### Fixed
- **`cmd/exrmakepreview` sampled the wrong source pixels.** v1.4.30 fixed the
  tone curve and left the spatial sampling wrong: this tool box-filtered where
  the reference point-samples, and mapped preview pixels with
  `srcW/targetW` rather than the reference's `(srcW-1)/(targetW-1)`, so every
  sample was shifted and the right and bottom edges were never reached.
  Measured on a noise image at `-w 15`, 476 of 660 preview bytes differed.
  Both are fixed; the preview is now byte-identical to the reference's.

  **The gate could not see this, and that is the more useful finding.**
  v1.4.30's check compared constant-colour fixtures across nine brightness
  levels — which is what caught the missing knee — and on a flat image every
  downsampling strategy agrees exactly. A check built entirely from constant
  fixtures verifies the tone curve and is blind to the sampling grid by
  construction. The comparison now includes a whole-preview byte-for-byte diff
  against the reference on a noise image.

  Credit where it is due: the divergence was found by a subagent that had been
  asked only to verify the tools, reported it as "expected and correct, NOT a
  bug" because it followed the box-filter instruction it had been given, and
  described the measurement precisely enough to show the instruction was wrong.

### Added
- `scripts/prevcmp.py`, comparing two files' preview attributes byte for byte.
  It walks the header rather than searching for the attribute name, because a
  preview's pixels are arbitrary bytes and can contain any pattern a search
  would look for.
- `TestPreviewSamplingGridMatchesTheReference`, on a ramp whose value is the
  column index so a preview byte names the column it came from. Mutation 62
  restores the count-based mapping; the tone-curve test survives it and only
  this one dies, which is the two blind spots being independent.

### Gate
- 275 checks, 0 failures, 0 skipped. 62 mutations, 0 mismatches.

## [1.4.30] - 2026-08-22

### Fixed
- **`cmd/exrmakepreview` produced a different preview from the tool it is named
  after.** It used the tone curve OpenEXR's documentation gives, which that
  documentation describes as "a simplified version of what exrdisplay does";
  the shipped `exrmakepreview` applies a soft highlight knee above 1.0 as well.
  Measured on constant fixtures, the two agree exactly at 0.18 — the exposure
  pivot — and diverge further the brighter the sample: 129 against 134 at 0.5,
  164 against 184 at 1.0, 200 against 252 at 2.0. **2304 of 3072 preview bytes
  differed.**

  Every structural check passed either way: valid file, right attribute size,
  right dimensions. A smoke test at mid grey would have called it correct. An
  EXR is scene-linear and unbounded, so the knee is the difference between a
  preview of a frame with a highlight in it and a preview of a white patch.

### Added
- **`scripts/clicmp.sh`**, comparing `exrstdattr`, `exrmakepreview` and
  `exrmanifest` against the libOpenEXR tools of the same name — the preview at
  nine levels from 0 to 8.0, because the divergence above was zero at 0.18 and
  grew with brightness, and one mid-grey fixture would have missed all of it.
- `TestPreviewToneCurveMatchesTheReference`, whose expected values are measured
  from the reference binary, so the curve is pinned for a contributor who does
  not have libOpenEXR installed. Mutation 61 removes the knee.

### Note on v1.4.29
- That release's entry described only the whole-image convenience layer. The
  commit also carried `cmd/exrstdattr`, `cmd/exrmakepreview` and
  `cmd/exrmanifest` — 790 lines — which were swept in by a `git add -A` while
  they were still being written, and were tagged without review, without a gate
  line, and without being mentioned. They built and passed vet and staticcheck,
  but the preview defect above was in that release and undetected. Recorded
  because a changelog that omits what shipped is worth less than no changelog.

### Gate
- 274 checks, 0 failures, 0 skipped. 61 mutations, 0 mismatches.

## [1.4.29] - 2026-08-22

### Added
- **`ReadImage` and `ReadImageFrom`**, the OpenEXRUtil `Image` layer: a whole
  part in memory as one float32 plane per channel, addressed in the data
  window's own coordinates. This is the answer to "read the file, I do not want
  to think about frame buffers"; everything below it stays available and is
  still what a pipeline that cares about memory should use.

  It is tested against the frame buffer path rather than against itself. A
  convenience reader that agrees only with itself can place every sample
  consistently wrong — which is what the RGBA reader's missing slice origin did
  until v1.4.26, and what four separate plane-coordinate defects did before
  that — so the expected values come from the path the gate checks against
  libOpenEXR sample for sample. Mutation 60 indexes the planes from (0,0)
  instead of the window and dies only against that comparison.

  Three refusals, each by name rather than a guess: a subsampled channel, since
  a plane per channel has nowhere to put one and resampling would make this
  layer quietly lossy where the layer below it is not; a deep part; and a UINT
  channel holding values above 2^24, which float32 cannot represent exactly.
  It allocates through `AllocateChannelsLimit`, not `AllocateChannels` — the
  latter returns an empty frame buffer past the allocation limit, and reading
  into an empty frame buffer produces a black image and no error.

### Gate
- 271 checks, 0 failures, 0 skipped. 60 mutations, 0 mismatches.

## [1.4.28] - 2026-08-22

### Added
- **`TiledRGBAOutputFile`**, the tiled half of the RGBA convenience layer
  (`ImfTiledRgbaFile.h`). It takes an image and writes a tiled file, optionally
  with a full mipmap pyramid box-filtered as the reference's own is. Tiled and
  levelled together are what make a plate usable for playback:
  `ReadRegionLevel` serves an HD viewport out of a 5K frame by reading only the
  tiles it covers at the level it needs, and neither half of that works on a
  scanline file.

  The pyramid is gated by libOpenEXR rather than by this library reading its
  own output, on a checkerboard fixture chosen for what it can distinguish. A
  decimated pyramid passes every structural check — right level count, right
  sizes, readable tiles — and is useless for the one thing a pyramid is for.
  Level 1 of a checkerboard is uniform 0.5 under a box filter and 0 or 1 under
  point sampling; `oiiotool --selectmip 1` reports 0.5, and mutation 59
  point-samples the reduction and dies against exactly that.

### Gate
- 271 checks, 0 failures, 0 skipped. 59 mutations, 0 mismatches.

## [1.4.27] - 2026-08-22

### Added
- **`IsComplete` and `PartComplete`**, libOpenEXR's `isComplete()`. They answer
  "did the writer finish?", not "can this be read?" — a distinction this
  package has to work to keep, because it rebuilds a damaged offset table at
  open time and completeness computed after that repair would be true for
  anything readable at all. The flag is captured before reconstruction, and the
  test zeroes a table entry then asserts both halves: the file still reads, and
  it reports incomplete. A half-written render that happens to be recoverable
  is still a half-written render, and a pipeline deciding whether to re-render
  wants the writer's verdict.

- **`UpdatePreviewImage`**, replacing a thumbnail in place without rewriting
  the pixels. The alternative is rewriting a frame that may be hundreds of
  megabytes on shared storage to change a few kilobytes, which for a sequence
  is the difference between a background job and an outage. Same dimensions
  only, as the reference requires, so the attribute's declared size and every
  chunk offset after it stay put; a file written without a preview is refused
  by name rather than silently grown.

  Gated against libOpenEXR rather than by round trip, deliberately: an in-place
  write into the middle of a header corrupts a file silently when the offset is
  wrong by one attribute, and this library would still parse the result through
  its own offset-table reconstruction. Mutation 58 lands the write eight bytes
  early — on the width and height instead of the pixels — and only the external
  check kills it.

### Gate
- 271 checks, 0 failures, 0 skipped. 58 mutations, 0 mismatches.

## [1.4.26] - 2026-08-22

### Fixed
- **The mutation harness accepted tests that do not exist**, and counted them as
  evidence. `go test -run ^TestThatIsNotThere$` runs nothing and exits 0; the
  harness read that as notfound, notfound is not killed, and not-killed is
  reported as "the pre-existing tests survived this defect" — the exact claim
  the harness exists to make, asserted from a test that never ran.

  Six manifest entries were in that state, including `TestB44Roundtrip` from
  v1.4.23 and `TestDecodeRGBA` from this release's own first draft. Every test
  name is now verified against the source before any mutation is applied, and a
  notfound at run time aborts instead of scoring. The check understands the
  `-run` patterns the manifest legitimately uses: alternation, a trailing `$`,
  and subtest paths.

- **A claim in v1.4.23 was wrong and is corrected here.** That entry said the
  pre-existing B44 round-trip tests survive a halved decoder bias. Repointed at
  tests that exist, they split: `TestB44RoundtripSimple` survives, its fitted
  0.1 tolerance being wide enough to pass a quarter-bias reconstruction, and
  `TestB44RoundtripVaried` catches it. The narrower statement still holds — a
  fitted tolerance can be wide enough to miss a real defect — but "only the
  derived ceiling dies" was not true, and it was not true because of the very
  defect this release fixes.

### Added
- **The RGBA convenience reader honours a data window that does not start at
  the origin.** A cropped render is ordinary in VFX and `RGBAInputFile` is the
  simplest reading API here, so it is the one a caller reaches for first; until
  now it refused every such file. It refused loudly and accurately, which is
  why this was a features-list gap rather than a defect, but it refused. The
  slices carry the window's origin now and the returned image's `Bounds()` is
  the data window, so a caller compositing a crop back into a full frame knows
  where it goes. A file at origin (0,0) is unaffected in every respect.
- Mutation 57 zeroes that origin again; `TestDecodeAndEncode` survives it and
  `TestRGBAReaderHandlesACropWindow` kills it.

### Gate
- 270 checks, 0 failures, 0 skipped. 57 mutations, 0 mismatches, every named
  test verified to exist.

## [1.4.25] - 2026-08-22

### Added
- **A head-to-head benchmark against libOpenEXR**, `scripts/exrbench` (Go) and
  `scripts/exrbenchcpp` (C++), writing and reading the same 1024x1024 RGB half
  image from the same sample function written out in both languages. This
  closes the Later item asking for fresh numbers against the C++
  implementation, and the numbers say something worth saying.

  **libOpenEXR defaults to no worker threads**; this library's scanline writer
  encodes chunks in parallel. Against a single-threaded reference we write zip
  3x and b44 4x faster; against a reference given the same 16 cores we lose
  everywhere. Quoting only the first would have been true and misleading, so
  the tool takes a thread count and the roadmap tabulates both.

  Reads are the weak side — single-threaded, and slower than even
  single-threaded C++ on zip and b44. DWA encode is the outlier at 7x slower
  than single-threaded C++ while ZIP encode is 3x faster, which is a property
  of that codec's inner loops rather than of the language.

- `BenchmarkDWACompressChunk`, so the DWA finding is reproducible. Profiled at
  1500 iterations, `dwaQuantize` is 56% flat and the cost is its
  twenty-candidate search per coefficient.

### Changed
- `dwaQuantize` tests for NaN and infinity with a half exponent-field bit test
  instead of two float64 conversions and two library calls, and its candidate
  loop is unrolled out of a closure. **This was expected to be a speed-up and
  was not** — 2.40 ms/chunk before, 2.48 after, which is noise. The change is
  kept because it is behaviour-identical, verified against the reference by the
  gate, and clearer; the negative result is recorded in the function so the
  next attempt starts from the search rather than repeating the cheap fix.

### Gate
- 270 checks, 0 failures, 0 skipped. The speed check reports the write ratio
  against single-threaded libOpenEXR rather than asserting a threshold — a
  threshold on a shared machine is a check that gets excused later — and fails
  only past 50x, where an inner loop is broken rather than merely slow. It
  states which thread setting it used rather than leaving it to be assumed.

## [1.4.24] - 2026-08-22

### Added
- **The vectorised B44 pack is back**, in 32-bit lanes. `shiftRoundSIMD` was
  removed from the amd64 build in v1.4.2 for computing in 16-bit lanes what
  ImfB44Compressor.cpp computes in `int`: `(tMax - t[i]) << 1` wrapped at 65536
  for any block whose ordered range exceeded 32767, so amd64 produced
  non-conforming B44 for wide blocks and the arm64-only gate never saw it.

  The arithmetic was the easy half. The trap was the narrowing step:
  `PACKSSDW` saturates at 32767, which would have clamped exactly the wide
  blocks the rewrite exists to serve — the same defect one instruction further
  along — and `PACKUSDW` is SSE4.1, outside amd64's SSE2 baseline. Each lane is
  biased into signed range before packing and XORed back after, exact across
  the full unsigned 16-bit range on plain SSE2.

  Measured, Rosetta rather than native so directional: `BenchmarkPackB44`
  271.8 to 202.9 ns/op (25%), `BenchmarkB44Compress` 182.8 to 213.4 MB/s.

- **The mutation harness can pin a test to a GOARCH.** Architecture-specific
  assembly was invisible to it: a mutation applied to `b44_amd64.s` changes
  nothing an arm64 test run can see, and the harness would have called that
  survived-by-everything rather than not-built. Mutation 56 removes the pack
  bias and runs under `GOARCH=amd64`; the pre-existing B44 round-trip and
  spec-vector tests survive it, because their blocks are too narrow to
  saturate, and only the new lane-width test dies.

### Gate
- 269 checks, 0 failures, 0 skipped. The new line reports by architecture
  rather than claiming everywhere: where amd64 binaries cannot be executed it
  says so and defers to the gate's amd64 job.

## [1.4.23] - 2026-08-22

### Added
- **The derived lossy bounds are asserted in Go**, closing the Later item that
  asked for B44 and DWA tolerances derived from their quantisation. The item
  was stale — the gate's header has carried the full derivations for some time,
  with the measured maximum printed beside each bound every run — but the
  bounds had no presence at the level the mutation harness reaches, and adding
  it measured the item's own thesis.

  Mutation 55 halves the B44 decoder's bias, offsetting every reconstructed
  sample by up to four times the derived 2^-5 bound — and **the pre-existing
  round-trip tests survive it.** Their tolerance is a fitted 0.1, wide enough to
  pass a quarter-bias reconstruction. Only the derived ceiling dies. That is
  the difference between the two kinds of bound in one line: fitted follows the
  regression downhill, derived stands still.

  The new tests state their headroom rather than hiding it: B44 worst observed
  0.00195 against 0.03125, DWA 0.00488 against 0.1. A derived bound buys
  invariance, not tightness; the per-run printed maximum is the fine-grained
  witness. And the first fixture was a gentle ramp B44 reproduced with zero
  error — every block fitted at shift zero, so the bound test measured nothing
  until the fixture forced a real shift in every block.

### Gate
- 268 checks, 0 failures, 0 skipped.

## [1.4.22] - 2026-08-22

### Added
- **Attribute and metadata conformance is now gated in both directions**,
  closing the Later item that said the reference had never been asked whether
  it agrees with this library's serialisation of the less common attributes.

  It has been asked, about every type this library models. `scripts/attrgen`
  writes one file carrying chromaticities, envmap, keycode, timecode, rational,
  string, stringvector, double, the float matrices and the integer and float
  vectors — with asymmetric values, so a swapped pair or a transposed matrix
  cannot compare clean — and `exrheader` prints every value back. In the other
  direction, `exrstdattr`, the reference's own attribute writer, sets the same
  values on a reference-written file and this library parses every one back
  exactly, the timecode's TV60 BCD packing included. The answer was yes on
  every count; what it had never been was verified, and the one time this
  question was asked before — floatvector, v1.4.15 — the answer was no.

  The ID manifest question the parity audit raised is settled by measurement:
  both of its descriptions were wrong. This library has no idmanifest type at
  all, and an unknown type is preserved as raw bytes byte-for-byte, so a
  reference-written manifest survives a round trip untouched and unread —
  absent-but-preserved, recorded in the features item where implementing it
  belongs.

### Gate
- 267 checks, 0 failures, 0 skipped. The signal check rejects a file whose red
  x differs in the third decimal.
- Mutation 54, `chromaticities-green-swapped`, applied to the reader and the
  writer symmetrically. The pre-existing round-trip test survives it; the new
  wire-order test, whose expected bytes are literals at their offsets, kills
  it. Same shape, same instrument, one more area where the round trip is now
  known to be the weaker witness.

## [1.4.21] - 2026-08-20

First item from the Later list: header validation now enforces the reference's
own boundary, closing the last known way this library could write a file
libOpenEXR refuses.

### Fixed
- **`Validate()` accepted headers the reference rejects.** A pixelAspectRatio
  of zero, negative, NaN or +Inf, an empty display window, or a negative
  screenWindowWidth each make libOpenEXR refuse the whole file with "Unable to
  open ... for read" — measured by writing every violation and handing it over,
  not read out of the reference's source. `Validate()` checked none of them, so
  a file carrying any was written happily and failed loudly at the far end of
  somebody's pipeline instead of at the write that caused it.

  The measurement also corrected the record in both directions: the audit's
  note missed the negative screenWindowWidth entirely, and the reference
  *accepts* a screenWindowWidth of zero and of NaN — so those are deliberately
  not refused, and the test asserts the acceptances as firmly as the refusals.
  Refusing more than the reference is its own divergence. NaN falls out
  naturally: it compares false against zero, so the negative check passes it
  exactly as the reference's does.

### Gate
- 265 checks, 0 failures, 0 skipped. The violating files are built byte by byte
  by `scripts/badheadergen.py` — this library refuses to write them now, which
  is the point — and the reference is asked about each directly, control file
  first. The control matters: the first version of the builder packed its
  attribute sizes big-endian, and every file it made, violations and control
  alike, was refused for that rather than for the violation. A refusal check
  whose control is also refused proves nothing.
- Mutation 53, `validate-accepts-what-reference-refuses`, disables all three
  bounds. The pre-existing `TestHeaderValidate` survives it.

## [1.4.20] - 2026-08-20

The gate and the mutation harness now run in CI, which is what "green CI" was
supposed to mean all along and did not.

### Fixed
- **Two amd64 assembly declaration errors**, found the first time the gate ran
  on an amd64 runner. `hasSSE41` was defined in assembly with no Go declaration
  anywhere and was called by nothing — dead code left behind by a feature check
  that moved elsewhere. `findMaxSIMD` declared a 16-byte argument frame for a
  10-byte one (a pointer and a `uint16` return); the code already wrote its
  result at the right offset, so the declaration was simply wrong.

  Neither was visible from this project's usual machine, which is arm64 and
  never builds them, and `go test` runs only a subset of vet's checks so the
  existing amd64 CI job passed straight over both. The gate now vets **the
  architecture it is not running on** as well, so which machine happens to run
  it stops deciding what it covers.

### Gate
- 264 checks, 0 failures, 0 skipped.
- CI gained a job that runs `scripts/validate.sh` with `STRICT=1` and then the
  mutation harness. STRICT makes a section that cannot find its oracle a
  failure rather than a skip, so the job cannot pass by measuring nothing. It
  builds OpenEXR 3.4 and OpenJPH from source, because the distribution's
  OpenEXR predates HTJ2K and an older reference would turn those rows into
  failures that say nothing about this code.

  Until now CI ran `go test`, race, coverage, fmt and build — and this project
  has been reporting "green CI" beside gate output produced locally. Both were
  true; together they read as more than they were.

  It runs on **both** architectures. A host can cross-compile and cross-vet the
  other one but cannot execute it, so running both suites means running the gate
  twice; that check is recorded as a note on each host rather than counted as a
  skip, because no machine can satisfy it and the sibling job does. Getting
  there took four attempts, each worth recording: a PATH override that removed
  the Go toolchain, `go build`'s "go: downloading" on a cold cache tripping the
  gate's requirement that it print nothing, the distribution's OpenImageIO being
  linked against a pre-HTJ2K OpenEXR, and OpenImageIO defaulting its install
  prefix to `<source>/dist` so it installed successfully somewhere nothing
  looks. The last of those presented as `oiiotool: command not found` inside a
  check that reported only "0 pixels", which is why that check now says what the
  dump began with.

## [1.4.19] - 2026-08-20

The last four areas from the parity audit, all of them deep. Three of its
claims reproduced, one did not.

### Fixed
- **Deep tiled levels below the tile size were unreadable.** A tile is short
  wherever it runs off the edge of the level it belongs to, and every level
  below the tile size is entirely short — level 3 of a 64x64 image tiled at
  16x16 is 8x8. The reader clipped tiles against the *data window* instead, so
  it expected a full-size tile at every level and the codec reported "corrupted
  ZIP data". Measured: levels 3 through 6 of a 7-level file unreadable, levels
  0 to 2 fine. The write direction was already gated, which is exactly why this
  survived — the gate exercised writing the levels, not reading the small ones
  back.

- **The deep compositor dropped every channel that was not R, G, B or A.**
  Measured at 0 of 192 Z samples and 0 of 192 AOV samples written, which for
  deep data is most of the point of having it. Z and ZBack needed handling of
  their own besides: they live in dedicated fields rather than in the sample's
  channel map, so the generic loop never reached them.

- **The deep compositor panicked on any band not starting at the top.** It
  sized its deep buffers for the band being composited while the deep reader
  addresses a frame buffer from the data window's first row, as every reader in
  this package does: "index out of range [4] with length 4" for rows 4 to 7 of
  a 12-row image.

- **`ReadRegion` refused a deep part by accident.** A deep chunk holds a
  sample-count table and a variable number of samples per pixel, so byte-range
  addressing does not apply to it — but it was attempted anyway and failed
  downstream with "compression: corrupted ZIP data", naming the wrong subsystem
  and sending anyone debugging it to the compression code. It now refuses by
  name.

### Not reproduced
The audit reported that a deep scanline read drops the top rows of any part
whose data window does not start at y=0, citing 318 of 760 rows zeroed on a
corpus. It does not reproduce: measured at windows of (0,0) and (5,7), every
pixel present and correct. The deep reader derives its chunk index from the
window's first row, which is what would have caused it, and does so correctly.
The corpus file in this repository has a window at (0,0) and so cannot be the
case described. A check is added anyway, so the behaviour is pinned either way
rather than resting on this having been looked at once.

### Gate
- 263 checks, 0 failures, 0 skipped. Three of these four are Go-side invariants
  with no external counterpart — the reference has no API for "composite this
  band and tell me which channels you wrote", and a refusal cannot be checked by
  asking another implementation to perform it. The reference still gates the
  deep formats themselves, sample by sample, in the deep sections above.
- Mutations 49 to 52: `deep-tile-clipped-to-image`, `composite-rgba-only`,
  `composite-band-sized-buffers` and `readregion-accepts-deep`. All four survive
  the pre-existing tests.

## [1.4.18] - 2026-08-20

Fifth fix from the parity audit: line order.

### Fixed
- **`lineOrder` was stored in the header and ignored.** Every scanline file was
  written front to back whatever it declared, so a file saying DECREASING_Y —
  "first scan line has highest y coordinate", in the reference's own words —
  was laid out ascending. A reader streaming the file rather than seeking
  through the chunk offset table gets the rows in the opposite order to the one
  the header promises.

  Nothing could catch this. libOpenEXR seeks through the offset table and does
  not care about the physical order, so it reads such a file without complaint;
  a round trip through this library is equally blind. Only inspecting the
  layout shows it, and the check added here does that by sorting the offsets
  rather than walking the table — walking the table shows ascending y for every
  file and measures nothing, which is part of why this survived.

  The offset table stays ordered by increasing y in both orders, because that
  is the index a reader seeks with. `Writer.WriteChunkPartAt` is new, so a
  writer emitting chunks out of order can say which slot it means rather than
  having it inferred from arrival.

### Added
- **RANDOM_Y is refused on a scanline part**, quoting the reference's own
  definition: `ImfLineOrder.h` says it is "only for tiled files; tiles are
  written in random order". A scanline part is chunks of consecutive rows and
  has no way to express it. It used to be accepted and written as increasing,
  producing a file whose header claimed something the format does not allow.

### Gate
- 262 checks, 0 failures, 0 skipped. Two new checks: the physical layout of a
  file in each order, and that the reference reads the same samples from both —
  so reordering the chunks is proved not to have disturbed the offset table.
- Mutations 47 and 48: `lineorder-ignored` and
  `random-y-accepted-on-scanline`. Both survive the pre-existing tests.

### A correction to the audit
The parity audit reported that the reference *refuses* a scanline file
declaring RANDOM_Y. It does not — `exrheader`, `exrpartdump` and `oiiotool` all
read one without complaint, because they seek through the offset table. The
defect is real and worth fixing, but it is a silent divergence from the
format's own definition rather than a loud failure, which is a different and
somewhat worse thing.

## [1.4.17] - 2026-08-20

Fourth fix from the parity audit: luminance/chroma. Three defects, and the
first is the one that mattered most.

### Fixed
- **The chroma channels carried the wrong quantity.** The format stores
  `(R-Y)/Y` and `(B-Y)/Y`; this library stored the plain differences `R-Y` and
  `B-Y`. That is perfectly self-consistent — its own reader undid its own
  writer exactly, so every round-trip test passed — and it means something
  different from what the file declares. The chroma of every YC file written
  here was wrong for every other reader, and every YC file written elsewhere
  was read wrongly here.

- **The chroma writer wrote each value at a quarter of its position.** It passed
  chroma *plane* coordinates to `SetHalf`, which takes window-absolute ones and
  divides by the channel's sampling — so the index was divided a second time and
  three quarters of the chroma plane was never written at all. Measured: 48 of
  64 cells left at zero on a 16x16 image.

- **The chroma upsampler made the same mistake on the way back**, reading a
  quarter of the plane over and over. This is the third and fourth instance of
  one bug — the row functions in 1.4.16 were the first two — so both call sites
  now scale by the slice's own sampling factor rather than by a literal.

  Together with 1.4.16, a file this library writes is now read by libOpenEXR
  with Y, RY and BY matching the format's definition to 2.4e-4, which is inside
  half precision.

### Changed
- `TestYCRoundTrip` now states its tolerance per fixture and keeps a
  deliberately pathological one. Storing the ratios is correct and worse
  conditioned than storing the differences: as Y approaches zero the ratios grow
  without bound, so averaging the chroma of a 2x2 block whose luminance varies
  reconstructs its darkest pixel poorly. Measured, worst channel error against
  the minimum luminance in the image: 0.0217 → 0.066, 0.275 → 0.0082,
  0.575 → 0.0047. That is the format's conditioning, and the dark fixture is
  kept to show it rather than removed to make a number look better.

### Gate
- 260 checks, 0 failures, 0 skipped. The check is deliberately not a round trip:
  `scripts/ycgen` writes a file, libOpenEXR reads its Y, RY and BY planes, and
  `scripts/yccheck.py` compares them against the definition computed
  independently from the source. With a signal check that rescaled chroma is
  rejected — the exact shape of the defect being fixed.
- Mutations 45 and 46: `yc-plain-differences` (symmetric) and
  `yc-chroma-plane-index`. Both survive the pre-existing tests.

## [1.4.16] - 2026-08-20

Third fix from the parity audit: subsampled channels. This was the largest of
them — broken on both axes, in both directions, on almost every codec, and
invisible to every test because each defect was applied identically to the
reader and the writer.

### Fixed
- **Horizontal subsampling put every sample in the wrong column.** The row
  functions are indexed by *stored* column — a channel with xSampling 2 has half
  as many columns as the window is wide — and their per-pixel fallbacks passed
  that index to an accessor that divides by xSampling again. Since the fast
  paths require xSampling of 1, the fallback is the only path a subsampled
  channel ever takes. Measured against libOpenEXR on a 16x16 file: **316 of 512
  samples wrong, on ten of the twelve codecs**, with the reference reading the
  files without complaint.

- **Vertical subsampling made every chunk the wrong size.** A channel with
  ySampling n stores a row only where the image row is a multiple of n, so a
  chunk carries fewer of its rows than of a full-rate channel's — and two chunks
  of equal height can differ in size. Every channel was contributing a row to
  every scanline. Measured: `none`, `rle`, `zips`, `zip` and `piz` produced files
  libOpenEXR **could not decompress at all**, and `pxr24` produced one it read
  with **359 of 384 samples wrong**.

- **PIZ and PXR24 then panicked rather than producing a wrong file.** Once the
  chunk sizes were right, both codecs still consumed a row per channel per
  scanline: `index out of range [768] with length 768`. Both now take the
  chunk's first row and derive each channel's row count from it.

- **Multi-part PIZ with a subsampled channel panicked.** That path handed PIZ
  the window's width for every channel, where the scanline path had always
  computed it per channel: `index out of range [128] with length 128`.

  All six codecs that can carry a subsampled channel now agree with libOpenEXR
  sample for sample, at 4:2:2 and 4:2:0, in both directions.

### Gate
- 257 checks, 0 failures, 0 skipped. A new section covers twelve codec and
  sampling combinations: `scripts/subsampgen` writes a file and reads it back,
  `scripts/exrpartdump` reads the same file with libOpenEXR, and the two are
  compared by key so a dropped channel is reported apart from a wrong sample.
  With a signal check, and a check that a codec which cannot carry ySampling
  above one refuses rather than panicking.
- The multi-part subsampled fixture gained a third part, compressed with PIZ,
  and both subsampled parts are now compared — checking only the first would
  have left the panic unseen.
- Mutations 42, 43 and 44: `row-fallback-double-divides`,
  `ysampling-rows-ignored` and `multipart-piz-full-width`. The first two are
  marked symmetric. All three survive the pre-existing tests and are killed only
  by the new ones, which is the measurement that says the old suite could not
  have caught them.

## [1.4.15] - 2026-08-20

Second fix from the parity audit: header attribute parsing.

### Fixed
- **`floatvector` carried a count prefix the format does not have.** The
  attribute is the float values alone; the count is the declared size divided
  by four, which is how the reference derives it. This library wrote a leading
  int32 and expected one, and each direction failed differently.

  Writing: the reference read one value too many, the count surfacing as a
  denormal. Measured with `oiiotool` on a vector of (1.5, 2.5, 3.5), the
  reference reported `4.2039e-45, 1.5, 2.5, 3.5`.

  Reading: a reference-written vector took the bits of its first float as a
  count, failed the size check, and since an attribute error fails the open, a
  single such attribute made the whole file unreadable.

  The old tests asserted the prefix, so the round trip they checked was
  self-consistent and wrong — the same shape as the ACES defect in 1.4.14.

- **An attribute's declared size was never reconciled against what its type
  read.** When the two disagreed the reader carried on from the wrong offset:
  every attribute after it was parsed from the middle of something else, and
  because the header ends at an empty name it could stop early with a partial
  header. The observable result was `Channels()` returning nil for a file
  libOpenEXR refuses outright — a parse failure surfacing as missing data
  instead of an error, which is the worst available outcome. `ReadAttribute`
  now checks it and names the offending attribute. An unknown type is still
  preserved as raw bytes and still consumes exactly its declared size.

### Gate
- 254 checks, 0 failures, 0 skipped. Two new checks: the reference reading a
  `floatvector` this library wrote, and nine Go-side assertions covering the
  wire format, the lying-size refusal and unknown-type preservation. The size
  reconciliation has no external counterpart — the reference has no API for
  "parse this header and tell me where you stopped".
- Mutations 40 and 41: `floatvector-count-prefix` and
  `attribute-size-unchecked`. The first is marked symmetric, since it was
  applied identically to reader and writer, which is exactly why no round trip
  could see it.
- The ACES fixture added in 1.4.14 used an unseeded noise pattern. A gate check
  whose tolerance is one ULP cannot be built on content that changes every run:
  it can pass repeatedly and then fail on an image nobody can regenerate. The
  pattern is seeded now and confined to [0, 1], where one half-float ULP is at
  most 2^-11, and the threshold is twice that — derived from the format rather
  than from what happened to pass. Three consecutive runs at 254 checks, 0
  failures.

## [1.4.14] - 2026-08-19

First fix from the libOpenEXR parity audit.

### Fixed
- **ACES colour conversion was wrong by up to 58% per channel.** It produced a
  well-formed file with the wrong colours: no error, no failed round trip.
  Measured against the reference `exr2aces` on a Rec.709 constant of
  (0.8, 0.2, 0.1):

  ```
  reference : 0.446045  0.244141  0.123413
  this repo : 0.317871  0.101868  0.079590
  ```

  Three places mixed two matrix conventions. Imath composes row vectors as
  `v*M`, so it stores its matrices transposed and its products read left to
  right; this file applies `M*v`. The Bradford constants had been copied in
  Imath's form, the adaptation product was composed in Imath's order, and so was
  the final RGB to XYZ to ACES chain — while `RGBtoXYZ` and the per-pixel
  application were `M*v`. The mixture is self-consistent enough to look right.

  All three are now `M*v`. The conversion matches the reference within one
  half-float ULP, which is the format's own precision rather than a tolerance
  chosen to pass.

  **Why nothing caught it.** Every check the area had went out through this
  library and came back through it, and a round trip cannot see a colour
  transform that is wrong in both directions. The pre-existing
  `TestChromaticAdaptation` looked like coverage — it asserts that equal white
  points give the identity — but a *consistently* transposed pair satisfies that
  exactly. It verified self-consistency, not correctness. The mutation added
  here restores the original code precisely, and that pre-existing test survives
  it; only the new checks kill it.

### Gate
- 252 checks, 0 failures, 0 skipped. Two new checks: two fixtures converted by
  both this library and the reference `exr2aces` and compared within one half
  ULP, and a signal check that the comparison rejects an unconverted file.
- A 39th mutation, `aces-bradford-transposed`.

### Recorded
- ROADMAP now lists, under Later, the features libOpenEXR has that this library
  does not — `isComplete()`, the tiled-RGBA writer, `exrstdattr`/`exrmakepreview`/
  `exrmanifest`, the OpenEXRUtil image layer, the C core API, the RGBA reader's
  refusal of non-zero data window origins, ID manifest interop, and header
  validation looser than the reference's. Those are absent features rather than
  wrong answers, so they are a separate target rather than part of this work.

## [1.4.13] - 2026-08-19

### Added
- **`File.ReadRegionLevel`** — a viewport of a chosen resolution level.
  `ReadRegion` is it at level (0, 0) and is unchanged.

  This is the call an HD view of a 5K plate needs. Everything under it already
  took a level; the one-call API was hardcoded to zero. Gated against libOpenEXR
  at three mipmap levels, with a mutation that resolves every request at level 0
  — the fixture's content differs per level by a constant, so a substituted
  level is unmistakable rather than merely blurry.

  Worth stating alongside it: the pyramid is the mechanism for lower-resolution
  display, and the codestream's own resolution levels are not. A mipmap level is
  computed by a real downsample filter when the file is written; a
  reduced-resolution decode of a float chunk averages reinterpreted bit patterns
  and is unusable for display wherever the image spans exponents or touches
  zero.

- `HTJ2KEncodeOptions.QualityLayers`, which **refuses**, and is present to say
  so with the measurement attached.

  Layers would be bitrate-scalable playback from the original frames. The
  mechanism works — decoding a rate-allocated three-layer codestream of
  half-float content, the first layer alone is 23.5% of the code-block data at
  0.8% worst-case error, no pixel more than 10% off. Truncation perturbs each
  coefficient by a bounded amount, and a float's bit pattern is roughly
  logarithmic in its value, so a bounded error there is a bounded *relative*
  error in the sample. That is the right behaviour for HDR and is emphatically
  not the reduced-resolution case.

  What stops it is the reference. libOpenEXR's HTJ2K support is OpenJPH, and
  handing OpenJPH a four-layer chunk produces *"The current implementation
  supports 1 quality layer only. This codestream has 4 quality layers"* — the
  file is unreadable by anything else. Unlike a precinct partition, which the
  reference reads exactly, that is not a trade worth offering, so it is refused
  rather than written silently. See the roadmap for what would unblock it.

### Gate
- 250 checks, 0 failures, 0 skipped. Two new checks: an 8x8 rectangle of three
  mipmap levels against libOpenEXR, and the multi-layer refusal beside a control
  that a precinct request and a default request still work.
- A 38th mutation, `region-level-ignored`.
- The mutation harness rejected its own manifest partway through this work: the
  precinct anchor had drifted when `apply` was edited, and it said so —
  *"anchor text occurs 0 times, manifest says 1"* — instead of silently testing
  nothing. That is the behaviour the anchor counts exist for, and it caught a
  case where the CHANGELOG's own anchored edits had not.

## [1.4.12] - 2026-08-19

### Documentation
- Supplies the CHANGELOG entries for **1.4.8 through 1.4.11**, and the ROADMAP
  items for the scanline viewport and the precinct opt-in. Those four tags
  shipped without them.

  Worth recording because the failure was silent and the shape is general. A
  pre-commit hook rejected one release command, which killed the *whole* command
  including the CHANGELOG edit in it; the commit was then re-issued on its own
  and the edit was not. Every later entry anchored its insertion on the previous
  version's heading, so once 1.4.8's entry was missing, 1.4.9's replacement
  found no anchor and did nothing, and so did 1.4.10's and 1.4.11's. Four
  releases of documentation disappeared without a single error.

  An anchored text replacement that silently succeeds when it matches nothing is
  the same defect as a test that passes when it checks nothing, and it was fixed
  the same way: the script that supplied these asserts that each anchor exists
  and is unique.

  The code, gate and tests of 1.4.8 through 1.4.11 were unaffected — this is
  documentation catching up with what those releases already did.

## [1.4.11] - 2026-08-19

### Added
- **A precinct partition, as an opt-in.** `compression.HTJ2KEncodeOptions` with
  `PrecinctSizeLog2`, reachable from either writer through
  `SetHTJ2KEncodeOptions`, plus `HTJ2KCompressOptions`. The default is
  untouched: a chunk written without asking is still what libOpenEXR would have
  written, which is the bargain this package makes with every other reader.

  Asking for a partition is the one thing this library will write that the
  reference encoder would not, so three things are gated separately.

  *The default is unchanged.* Pinned against Scod bit 0 of the COD marker — the
  codestream's own statement about whether it carries a partition — and not only
  by comparing the optioned and un-optioned paths against each other. That
  comparison alone is not enough, and a mutation proved it: forcing precincts on
  by default moves every entry point together and they still agree. The first
  version of that test survived the mutation.

  *The reference still reads it.* libOpenEXR 3.4.14 reads a precinct-partitioned
  file to the same 262144 samples as the plain one, exactly. That was the open
  question rather than an assumption.

  *And it buys something.* On a 512x512 chunk a 128x128 region decodes 66794
  code-block bytes instead of 151960, for 2.51% more file. What it is really for
  is addressability: without a partition a resolution is a single packet
  covering the whole chunk, so the packet index returns all of it however small
  the region — 18 of 18 packets, 100% of the bytes. That is the ceiling this
  lifts, and it is why the trade is offered rather than taken.

### Gate
- 248 checks, 0 failures, 0 skipped.
- A 37th mutation, `htj2k-precinct-default-on`, writes a partition when none was
  asked for. No external oracle can catch it — the reference reads both files
  identically — so only the codestream's own signalling can.

## [1.4.10] - 2026-08-19

### Added
- **`File.ReadRegion` serves a scanline part.** It refused them outright before,
  which mattered more than it sounds: scanline is the format's default storage,
  so the viewport path applied to a minority of the EXRs in the world.

  The geometry differs from a tiled part in both directions. A scanline chunk is
  the full width of the data window by 32 or 256 rows, so a viewport pulls whole
  rows and the chunk-level saving is weaker — a 128x128 rectangle of a
  reference-written 512x512 file reads 9 of 32 chunks and 299886 of 1066785
  bytes. For HTJ2K, though, the viewport is a small part of a very wide chunk,
  and that is where the codestream saving is largest: a 256x256 viewport of a
  2048x512 scanline part decodes 31254 of 57096 code-block bytes, against a
  256x256 tile where the chunk is already viewport-sized and nothing can be
  skipped at all.

  Subsampled channels are refused rather than guessed at, as on the tiled path.

### Gate
- 246 checks, 0 failures, 0 skipped. A new check reads a rectangle of a scanline
  file oiiotool wrote and compares it against `scripts/exrpartdump`'s reading of
  the same file, so nothing this library produced is in the comparison, and
  asserts the chunk and byte counts fell.
- A 36th mutation, `scanline-region-origin`, takes the region's columns as
  absolute rather than relative to the data window — invisible at a window of
  (0, 0), which is what every scanline fixture here used before.

## [1.4.9] - 2026-08-19

Reduced-resolution decode of an HTJ2K chunk works, and the refusal it replaces
turned out to be a measurement error rather than a limitation.

### Fixed
- **`HTJ2KDecodeOptions.ReduceResolution` is honoured.** A chunk decodes at
  half, quarter or eighth resolution and costs proportionally less — on a
  256x256 float chunk, reduce 1 puts 66% of the code-block bytes through the
  block coder, reduce 2 34%, reduce 3 15%. Bit-identical to
  `ojph_expand -skip_res` on the chunk's own codestream at four levels.

  The refusal rested on comparing a reduced decode against a downsample of the
  full decode. That is not what a reduced decode produces — the LL band at
  resolution r is the image the wavelet reconstructs at that scale, not an
  arithmetic average of the finer one — so the two disagreed by construction and
  the disagreement was read as a defect. Against the reference's own reduced
  decode, this library was already exact.

### Read this before using it
A reduced decode is **not a proxy image**, and that is the format's doing rather
than this implementation's. An EXR HTJ2K chunk carries float samples as
reinterpreted bit patterns under an NLT point transform, so the wavelet runs
over bit patterns and the reduced LL is a log-domain average of them. Measured
on a ramp over [0, 2): one level of reduction produces values from 2.2e-23 to
17.75, and `ojph_expand` produces the same values bit for bit. Anything wanting
a viewable half-resolution frame must downsample the samples, not the
codestream. What a reduced decode buys is cost.

### Changed
- `go-jpeg2000` is now v1.5.6, which is where the reduced decode lives, and
  which also stopped silently wrapping a coefficient that has no sample to map
  back to — 9 of 256 samples wrong against OpenJPH on extreme content, reported
  now rather than returned.

### Gate
- 245 checks, 0 failures, 0 skipped. A new check decodes one tile through the
  EXR API at four reduction levels and compares each against
  `ojph_expand -skip_res` on the codestream it extracted from that same chunk,
  so the two decoders are compared on identical bytes.
- A 35th mutation, `htj2k-reduce-dropped`, has the option silently ignored. It
  is the shape of defect this whole area was built around, and the dimensions
  are what notice.
- `scripts/exrreduce` (with a self-contained PFM comparator, so this
  repository's gate needs nothing from go-jpeg2000's scripts) and a
  single-channel fixture from `scripts/viewportgen`, since PFM carries one or
  three components and two have nowhere to go.

## [1.4.8] - 2026-08-19

Opening a file no longer reads the file. Until now it did, which made the
byte-range path worth nothing in the case it was built for.

### Fixed
- **`Open` fetched the entire file, and refused any file over 64 MiB.** The
  header's length was computed as `size - 8` — the whole rest of the file — so
  `Open` pulled all of it into memory, and the 64 MiB DoS bound meant for the
  header was applied to that figure and rejected every larger file. A
  4096x4096 float frame is 55 MiB; a 5632x5632 one is 100 MiB and could not be
  opened at all.

  Measured on v1.4.7, counting bytes at the `io.ReaderAt`:

  ```
  1024x1024  (3.7 MiB): Open read 3868638 bytes (100.0% of file)
  2048x2048 (14.3 MiB): Open read 14950734 bytes (100.0% of file)
  4096x4096 (54.6 MiB): Open read 57213503 bytes (100.0% of file)
  ```

  So `File.ReadRegion` fetching 2% of a frame was pure addition on top of 100%
  already fetched. The chunk offset table, `ChunkRange`, `ChunksForRegion` and
  the viewport read were all real and all pointless from a cold open.

  `Open` now fetches a 64 KiB prefix and parses the headers and offset tables
  out of it. When one prefix is not enough it grows — and grows *exactly*,
  because once the headers have parsed the chunk counts are known and so is the
  table's size, so a large file costs at most one further fetch rather than a
  doubling search. The 64 MiB bound now applies to the header, which is what it
  was for.

  The same measurement after:

  ```
  1024x1024  (3.7 MiB): Open read 65544 bytes (1.7% of file)
  4096x4096 (54.6 MiB): Open read 65544 bytes (0.1% of file)
  5632x5632 (100.5 MiB): Open read 65544 bytes (0.1% of file)   <- previously refused
  ```

  End to end, a 256x256 viewport of a 5632x5632 HTJ2K frame now costs **1.0% of
  the file**, open included. On v1.4.7 the same read cost 101.7% of a 4096x4096
  frame, and the 5632 one could not be opened.

### Gate
- 244 checks, 0 failures, 0 skipped. A new check pins all three properties: a
  prefix rather than the file, exact growth when the offset table is larger than
  one prefix (16384 chunks, a 128 KiB table, opened in 196931 bytes across 4
  calls), and a file past the header cap opening at all.
- A 34th mutation, `open-reads-whole-file`, restores the whole-file prefix.
  Nothing about correctness changes when it is applied — every sample still
  reads back — so only a test that counts bytes at the `ReaderAt` can see it.
  That is why the added test counts.

## [1.4.7] - 2026-08-19

Fixes [#7](https://github.com/mrjoshuak/go-openexr/issues/7). A frame buffer
that does not cover the pixels being read or written is now an error naming the
mismatch, instead of a write past the end of every plane.

### Fixed
- **A mismatched frame buffer corrupted memory silently.** This library
  addresses a frame buffer in the data window's own coordinates, and wrote
  through unchecked pointer arithmetic. A buffer allocated for a window at the
  origin, against a file whose data window is somewhere else, therefore did not
  cover the rectangle being read — and the reader wrote outside it and returned
  nil. Measured on v1.4.6 with a 10x8 buffer at (0, 0) against a data window at
  (5, 3): **30 float32 words overwritten past the end of each of four planes**,
  no error. The report described it as wrong pixels; wrong pixels were the
  visible part.

  `Slice` now declares how much storage it has, every constructor in this
  package sets it, and `ScanlineReader.ReadPixels`, `ScanlineWriter.WritePixels`
  and the tiled decode path check coverage before touching anything. The row
  functions clip as a backstop for any path that does not check.

  **What this means for callers.** A read or write that was quietly landing
  outside its buffer now returns `ErrFrameBufferTooSmall`, wrapped with the
  channel, the storage it declares and the rectangle asked for. That is a
  behaviour change for code that was already wrong, and it is the point: the
  error says what to fix. Nothing that was correct changes.

  Correct usage was, and remains, `AllocateChannels(channels, dataWindow)` — or
  any buffer whose window is stated with `Slice.WithOrigin`. Band-shaped buffers
  work and are gated: allocate for the absolute rows you intend to read, and
  read those rows.

  A `Slice` built as a struct literal declares no extent and is checked as
  before, which is to say not at all. Nothing existing breaks.

### Added
- `ErrFrameBufferTooSmall`, `FrameBuffer.CheckCoverage`, `Slice.Width`,
  `Slice.Height`, `Slice.HasExtent`, `Slice.Covers` and `Slice.CoversBox`.
- `NewRGBAFrameBufferForWindow`, and `OriginX`/`OriginY` on `RGBAFrameBuffer`.
  `NewRGBAFrameBuffer` leaves the origin at zero, which is right only when the
  data window starts there; the existing test for an offset window used it and
  was one of the paths writing out of bounds.

### Gate
- 243 checks, 0 failures, 0 skipped. A new block asserts both halves: a covering
  buffer reads exactly — the whole window and a band of it — and a short one is
  refused with a guard band proving nothing past the planes was touched.
- A 33rd mutation, `framebuffer-coverage-check`, removes the coverage check. The
  guard-band test is what kills it, which is deliberate: an assertion on the
  error message alone would pass against a version that still corrupted memory.

## [1.4.6] - 2026-08-19

A rectangle of a tiled file can now be read without reading or decompressing the
rest of it, and what that saves is measured rather than asserted.

### Added
- **`File.ReadRegion`.** It resolves a rectangle to the tiles that hold it by
  reading chunk headers alone, fetches only those chunks, and for HTJ2K decodes
  only the code-blocks the rectangle can reach. `RegionSamples` carries one
  float32 plane per channel in the region's own coordinates, together with the
  chunks read, the file bytes read, and the code-block bytes decoded and
  skipped.

  Measured by the gate against libOpenEXR on a 512x512 HTJ2K file in 256x256
  tiles with its data window at (13, -7), for a 128x128 rectangle straddling two
  tiles: 2 of 4 chunks, 13856 of 25905 file bytes, 11114 code-block bytes
  decoded against 2017 skipped, and every sample identical to what the reference
  reads for the same rectangle.

  Two limits are stated rather than left to be inferred. The codestream saving
  is modest because the format fixes it: an EXR HTJ2K chunk must be the chunk
  the reference would have written — 128x32 code-blocks, five decompositions, no
  precinct partition — so addressing is per code-block, and a code-block's
  influence spans about 64 samples at the lowest resolution. Below roughly a
  256x256 tile nothing can be skipped at all and the whole saving is at the
  chunk level. And HTJ2K is the only compression with an interior to address; a
  ZIP chunk decompresses whole or not at all, so for every other codec this
  saves the chunk reads and reports a skipped count of zero. The gate asserts
  that zero on a ZIP file `exrmaketiled` wrote, because claiming a saving that
  does not exist is the easiest way for this to overstate itself.

- `HTJ2KPartialResult.DecodedBytes` and `.SkippedBytes`, so a region decode of a
  chunk reports what it spent. A region decode that decompressed everything and
  cropped would return identical samples; this is what tells the two apart.

### Changed
- `go-jpeg2000` is now v1.5.4, which is where the region decode itself lives.

### Internal
- The tiled reader's decompression switch is a function, `decompressTileData`,
  rather than a block inside `ReadTileLevel`. `ReadRegion` decompresses tiles it
  fetched by byte range, with no frame buffer and no level walk, and a second
  copy of that switch would be a second place for a codec to go missing — which
  is exactly how HTJ2K came to be absent from the tiled path in the first place.

### Gate
- A new section, "viewport reads: a rectangle costs a rectangle": eight checks
  covering the whole-window control, the rectangle against the reference's own
  samples, the chunk-level and code-block-level savings, the signal check, and
  the same rectangle read out of a ZIP file written entirely by OpenEXR's tools.
  242 checks, 0 failures, 0 skipped.
- A 32nd mutation, `region-tile-origin`: `ReadRegion` places a tile at its tile
  index times the tile size, dropping the data window's origin. It survives the
  origin-window test and is killed by the offset-window one, which is why the
  test fixtures now run at both (0, 0) and (13, -7). Every coordinate system a
  viewport read touches coincides at the origin.

## [1.4.5] - 2026-08-19

Frame buffer coordinates are window-absolute again, and every storage type in
the format is now gated in both directions with no measured gaps left.

### Fixed
- **Frame buffer coordinates are the data window's own again** (issue #5).
  v1.4.4 stopped the garbage collector throwing `found bad pointer in Go heap`
  by removing the origin bias from `Slice.Base`, which made coordinates
  window-relative and moved the problem onto callers holding image coordinates.
  `Slice` now carries the window's minimum as `OriginX`/`OriginY` and
  `PixelAddr` subtracts it, so `Base` stays inside its allocation *and*
  `GetFloat32(x, 4096)` means row 4096 of the image. Code written against
  v1.4.2 needs no change; code adapted to v1.4.4's relative indexing does.

  Converting the internal paths found four defects, each invisible while every
  window started at (0, 0): the scanline reader and writer, the tiled reader and
  writer, and the multi-part scanline and tile packers all indexed relative to
  the window; `ReadRowHalf` and its siblings held two conventions in one
  function, the fast path treating `xStart` as window-relative and the
  per-pixel fallback as absolute, so which was right depended on the pixel
  type; and `RowAddr` named absolute column zero, seven pixels before the row's
  own data for a window at x=7.
- **Subsampled channels in multi-part parts were packed at the full width.** A
  channel with `XSampling` 2 stores every second column and contributes half as
  many samples per line; packing the full width made the chunk longer than the
  format says and put every channel after it at the wrong offset.
  `NewMultiPartWriter` now also refuses `YSampling` above 1, which removes whole
  rows and which the chunk layout cannot express, exactly as `ScanlineWriter`
  refuses it.
- **`DeepTiledWriter` could only write one resolution level.** Its offset table
  was sized for one level and indexed by `tileY*tilesX + tileX`, so every level
  after the first overwrote the first one's slots — while the reader had always
  derived the index per level. Both now share one derivation. It also captured
  the tile description at construction, so a caller asking for a mipmap through
  `SetTileDescription` got a single-level file and no indication.
- **HTJ2K was not implemented for tiles at all.** Both identifiers were missing
  from the tiled compression switch, so a tiled header declaring `htj2k256` or
  `htj2k32` failed at write time.
- **The chunk offset table was written only by `Close`.** A caller who never
  called it left a file whose table was all zeros: this library's reader
  recovered by scanning and the reference, which locates every chunk through
  the table, did not. The table is now written as soon as the last chunk the
  header promised has been written, so a complete image is complete either way
  and the two files are byte-identical.

### Added
- Deep parts in multi-part files: `MultiPartOutputFile.SetDeepFrameBuffer` and
  `WriteDeepPixels`, sharing the single-part chunk packing rather than
  repeating it, with the version field's deep flag set when any part is deep.
- `DeepImageState`, `Header.SetDeepImageState`/`DeepImageState` and
  `VerifyDeepImageState`. The attribute is a claim about the samples that
  nothing in the format checks, so a file declaring "tidy" over unsorted or
  overlapping samples is accepted everywhere and shows up much later as a
  subtly wrong composite; the verifier is what makes the claim falsifiable.
- `File.ChunkRange`, `ChunkRanges`, `NumChunks`, `ChunksForScanlines` and
  `ChunksForRegion`: a chunk's byte range without decompressing it, and the
  chunks a row range or a viewport touches. Composed with go-jpeg2000's packet
  index, a 32x32 viewport of a 128x128 HTJ2K image resolves to 1 of 16 chunks,
  674 of 6611 bytes, and then to individual packet ranges — before any pixel
  data is read.
- `HTJ2KDecompressPartial` and `HTJ2KDecodeOptions`, which expose the
  codestream's own resolution, region and quality-layer capabilities. Two of
  the three are refused by the codec today rather than honoured; the tests
  assert the refusal so this package does not appear to offer more than it
  delivers.
- `Slice.WithOrigin`, for a slice built over a bare buffer whose window does not
  start at the origin.

### Validation
The gate runs 234 checks with no failures, no skips and no measured gaps, from
209 at v1.4.4. New oracles were needed twice because oiiotool cannot do the job:
`scripts/exrpartdump` (oiiotool refuses subsampled channels outright) and
`scripts/exrdeeptiledump` (`--selectmip` does not compose with `--dumpdata` for
deep images, so every level but the first comes back empty). Three gap rows
turned out to name the wrong tool rather than an unmeasurable property —
`exrmaketiled` tiles a uint file, `exrmultipart -combine` assembles multi-level
multi-part fixtures, and generated mipmap levels can be checked against the
reference's own filter by properties that hold whatever filter each side chose.

The mutation manifest holds 31 entries across every codec, each killed by
something.

## [1.4.4] - 2026-08-19

Closing the read directions for tiled and multi-part files found a memory-safety
defect that had been present the whole time and could not be reached from any
test this repository had, because every one of them read back through the same
wrong arithmetic that wrote.

### Fixed
- **Reading or writing any image whose data window did not start at (0, 0)
  wrote outside the frame buffer.** `AllocateChannels` biased `Slice.Base` by
  the data window origin, so `PixelAddr` expected absolute image coordinates,
  while every reader and writer in the package addresses the frame buffer
  relative to the data window — `ScanlineWriter` computes `bufY := y - minY`,
  and the tiled path indexes each level from zero. For a window at (17, -9) the
  two disagreed by 1,118 bytes on a 64x48 half image, and because `Slice` writes
  through an unchecked `unsafe.Pointer` the disagreement did not raise an error:
  it corrupted the heap. Reading a reference-written ripmapped file with an
  offset window crashed the Go runtime outright with `marked free object in
  span`. A caller reading back through the same addressing saw correct values,
  which is why no round trip ever caught it, and why the smaller cases appeared
  to pass while silently writing out of bounds. The bias is gone; the pixel at
  the data window's minimum corner is buffer position (0, 0), as the rest of the
  package always assumed.

### Added
- The read direction is gated for tiled and multi-part files, so every storage
  type in the format is now checked in both directions. `scripts/exrtileread`
  and `scripts/exrmpread` read files the reference wrote and are compared
  against the reference's own reading of the same file — 36 tiled fixtures
  across three level modes, four codecs, exact and partial tile fits and an
  offset data window; and multi-part fixtures with scanline and tiled parts,
  compared channel by channel with every difference threshold pinned to zero.
  Nothing this library wrote takes part in either. The gate runs 209 checks, up
  from 157.
- `exr/framebuffer_origin_test.go` asserts that every address a frame buffer's
  slices can produce lies inside the buffer allocated for them, for windows with
  positive, negative and mixed origins — the invariant whose absence hid the
  defect above — and `scripts/mutation/mutations.json` gained an entry that
  reintroduces the bias and confirms the new tests catch it while the existing
  round trips stay green.

## [1.4.3] - 2026-08-19

Tiled, multi-part and deep images are now gated by the reference implementation
in the write direction, and deep images in both. Thirteen defects fell out of
the first runs. Every one of them produced a file the reference refuses to open or
reads wrongly, and every one was invisible to the existing suite, because a round
trip reads a file back with the same assumption that wrote it. The gate grew
from 44 checks to 157, and prints ten measured gaps on every run. Five new
entries in `scripts/mutation/mutations.json` reproduce these defects and
confirm the new checks die on them — for four of the five, the pre-existing
round-trip tests stay green, which is the false-assurance shape itself.

### Fixed
- **A tile's offset was recorded in the slot the write arrived in, not the slot
  its coordinates name.** The format indexes a tiled part's chunk offset table
  by tile coordinate — level major, for a ripmap y level major, then tile row,
  then tile column — and a reader looks a tile up by coordinate, so any write
  order other than the canonical one produced a file the reference rejects
  outright: `(EXR_ERR_BAD_CHUNK_LEADER) Corrupt tile (0, 0), level (0, 0)
  (chunk 0): bad tile x coordinate (2, expect 0)`. The reference's own writer
  documents that tiles may be written in any order. `Writer.WriteTileChunkPart`
  now computes the slot from the coordinates (`tileChunkIndex`), so `TiledWriter`
  and `MultiPartOutputFile` accept any order, and `scripts/validate.sh` writes
  three fixtures — one level, mipmap and ripmap — in reverse order to hold them
  to it.
- **`Header.Validate` accepted a tiled header with subsampled channels.** The
  format forbids them, and the reference refuses to open such a file: `channel
  'BY': x subsampling factor is not 1 (2) for a tiled image`. This library wrote
  one happily. `Validate` now returns `ErrTiledSubsampling`, so both the tiled
  and the deep tiled paths refuse it before a byte is written. This is also what
  makes the nearby `XSampling`/`YSampling` divides that `TiledWriter` and
  `MultiPartOutputFile` omit when building a `PIZChannel` unreachable rather than
  merely untested: the file is illegal before the codec sees it.

- **A multi-part file containing a tiled part was unreadable.** The version
  field set the tiled flag whenever any part was tiled, alongside the
  multi-part flag. The two are mutually exclusive — a multi-part file states
  each part's storage in that part's own `type` attribute — and OpenEXR
  rejects the file before reading a pixel:
  `EXR_ERR_FILE_BAD_HEADER Invalid combination of version flags`. Every
  multi-part file this library wrote with a tiled part was refused as a whole
  by the reference implementation.
- **Parts whose data window did not start at y=0 were written from the wrong
  scanlines.** `MultiPartOutputFile` addressed the caller's frame buffer in
  image coordinates while the rest of the package addresses it relative to the
  data window, so a part with an inset or negative origin was shifted by the
  origin and read past the end of the caller's buffer. Tiled parts had the
  same defect in Y. Measured against the reference: 100% of samples differed.
- **Writing a part a scanline at a time produced an unreadable part or an
  error.** `WritePixels` emitted a chunk per call, so any codec that packs
  several scanlines into a chunk got chunks off the grid the format anchors at
  the data window's first scanline, then failed with "too many chunks
  written". Chunks are now emitted whole, and lines that do not yet complete
  one are held.
- **Parts declaring HTJ2K compression were stored uncompressed.** The
  multi-part compressor had no HTJ2K case and fell through to a default that
  returned the samples unchanged. The result still reads back — a chunk no
  smaller than its unpacked size is raw by definition — so the only symptom
  was a part that advertised a compression it had never had applied. The
  default now returns an error instead of silently storing raw.

- **Every deep image this library wrote was unreadable outside it.** Deep
  scanline and deep tiled writing had never been read by anything but this
  library's own reader, which shared each of the defects below, so the round
  trip was green and the files were not OpenEXR:

  - the deep scanline chunk header was 20 bytes rather than 28 and the deep
    tile chunk header 32 rather than 40, both omitting the trailing
    `unpackedSizeOfSampleData`. Nothing else in a deep chunk says how many
    samples it holds, so OpenEXR could not size its buffer and answered "Some
    scanline chunks were missing or corrupted";
  - a single-part deep tiled file set the tiled bit *and* the deep bit in the
    version field. Those two are mutually exclusive — what makes such a file
    tiled is its `deeptile` type attribute — so the reference refused every
    deep tiled file at the header with "Invalid combination of version flags";
  - the sample data was stored pixel-major (all channels of pixel 0, then all
    channels of pixel 1). The format stores it one scanline at a time and,
    within a scanline, one channel at a time, every sample of every pixel for
    that channel before the next channel begins. Files read as scrambled;
  - the pixel offset table accumulated across the whole chunk or tile. The
    counts are cumulative along each scanline and restart on the next one;
  - a deep tile that hangs off the right or bottom edge of the data window is
    stored clipped, and the reader assumed a full tile;
  - a block that compression does not make smaller is stored raw, which is how
    the format distinguishes the two — there is no flag. The readers always
    tried to decompress, so every deep file the reference wrote came back as
    "corrupted ZIP data", and the writers always compressed.

- **Deep files could be written with ZIP and PIZ.** Only NONE, RLE and ZIPS are
  permitted for deep data; the reference rejects anything else on open with
  EXR_ERR_INVALID_ATTR "Invalid compression for deep data" (measured for ZIP,
  PIZ, B44 and both HTJ2K variants). `IsDeepCompressionSupported` said ZIP and
  PIZ were fine, and the PIZ path silently ZIP-compressed the data while the
  header claimed PIZ. Both deep writers now return `ErrDeepNotSupported`
  instead of producing a file no other reader will open.

### Added
- `scripts/tiledgen` writes 24 tiled fixtures — one level, mipmap and ripmap;
  tile sizes that divide the image, that leave partial tiles on both edges, and
  that are larger than the image; both rounding modes; a data window that does
  not start at the origin; `none`, `rle`, `zip`, `zips`, `piz`, `pxr24`, `b44`,
  `dwaa` and `dwab`; and both `WriteMipmapTiledImage` and
  `WriteRipmapTiledImage` — and beside each one the samples it must hold and the
  geometry it must claim.
- `scripts/exrtiledump` reads those files with the OpenEXR reference
  implementation itself and prints every sample of every level, so nothing in
  this library participates in checking them. `scripts/validate.sh` gained 32
  checks that compare all 456,220 samples, diff the reference's level arithmetic
  against this library's, cross-check level 0 with `oiiotool`, and run three
  controls first: the reference's own `exrmaketiled` output must satisfy the same
  expectation, `oiiotool` must round-trip its own tiled output, and the
  comparator must report a difference it is given deliberately.
- `ErrTiledSubsampling`, and `scripts/testdata/tiled_subsampled_invalid.exr` —
  a file this library wrote before the guard existed, kept so the gate can
  confirm every run that the reference still refuses it.
- Multi-part files are gated against the reference implementation.
  `scripts/multipartgen` writes six of them — an embedded-proxy pair, three
  differing data windows including a negative origin, eight codecs one per
  part with HTJ2K beside ZIP and PIZ, four unrelated channel layouts, a
  scanline part beside two tiled parts, and a scanline master beside a
  mipmapped tiled proxy — with the intended samples beside each part as plain
  PFMs, one per channel per resolution level, and `scripts/validate.sh` asks
  the reference, part by part, level by level and channel by channel, whether
  the file holds them. The gate runs 97 checks, up from 44, and includes a
  control (the reference reading its own two-part file through the same
  procedure) and two signal checks (the same comparison against deliberately
  wrong truth, which must fail).
- `NewMultiPartWriter` refuses parts that disagree about an attribute every
  part must share — display window, pixel aspect ratio, time code,
  chromaticities — with `ErrConflictingAttributes`. OpenEXR rejects such a
  file on both writing and reading, so it could only ever be opened by this
  library.
- Every part of a multi-part file now declares its own `chunkCount`, which the
  format requires and the reference implementation always writes.
- `scripts/validate.sh` gates deep images against the reference implementation,
  in both directions: `scripts/deepgen` writes deep scanline and deep tiled
  fixtures with 0 to 4 samples per pixel (including an entirely empty scanline
  and an entirely empty tile) for each permitted codec, and `oiiotool
  --dumpdata` is asked to read back every sample of every pixel, compared by
  `scripts/deepdiff.awk`; and this library is asked to read deep images the
  reference itself wrote, compared against the reference's own reading of them.
  A control confirms `oiiotool` round-trips its own deep output first, so a
  broken oracle stays distinguishable from a defect. 28 checks, taking the gate
  from 44 to 72.
- `exr/deep_wireformat_test.go` asserts the deep chunk layout byte for byte —
  header sizes and fields, the per-scanline sample count table, channel-major
  sample order, edge-tile clipping and the version flags — so the format is
  held even where `oiiotool` is not installed.

## [1.4.2] - 2026-08-19

### Fixed
- **B44 encoding produced non-conforming output on amd64.** The SSE2 pack
  routine computed `(tMax - t[i]) << 1` in 16-bit lanes (`PSUBW`, `PADDW`,
  `PSRLW`), so it wrapped at 65536 whenever that difference exceeded 32767 —
  reachable for any block spanning a wide enough range once the ordered
  transform has flipped the negatives. `ImfB44Compressor.cpp` does the same
  arithmetic in `int`. amd64 builds therefore wrote B44 blocks the reference
  decodes differently, while arm64 builds were correct.

  Every conformance run had been on arm64, where this path has always been
  scalar, so nothing local caught it; CI did. The vectorised routine is removed
  rather than patched — fixing it means widening to 32-bit lanes, and shipping
  assembly that cannot be verified on the machine at hand is what produced the
  defect. amd64 now uses the same scalar path as arm64, at the cost of roughly
  the 23% B44 encode win the assembly bought. See ROADMAP.md.

### Added
- `scripts/validate.sh` runs the test suite under the other `GOARCH` as well,
  so an architecture-specific defect is caught locally rather than by CI.
- `ROADMAP.md`, ordered around what codestream-level access to HTJ2K chunks
  makes possible, with the reasoning recorded.

### Documentation
- The README stated the opposite of what is now true in its most load-bearing
  places: HTJ2K was recorded as having no external oracle in either direction,
  OpenImageIO was said to be unable to read our HTJ2K output, and PXR24 write
  was listed as uncovered. All corrected against measurements.
- The HTJ2K read direction is stated honestly rather than claimed: OpenImageIO
  cannot write an HTJ2K EXR, so no reference-written file exists for us to read.
  Thirty of the thirty-six combinations are verified both ways; the six HTJ2K
  ones are verified writing only, and the table says so.
- The overview leads with what the library does rather than what was fixed, and
  opens with a short description of the format for readers who have not used
  OpenEXR before.
- The codec count was given three different ways. OpenEXR has 11 compression
  methods across 12 IDs, because HTJ2K appears as both HTJ2K256 and HTJ2K32; the
  README now says that once and consistently.
- Line coverage is no longer the headline verification claim. It is listed last,
  behind the reference-implementation gate and the mutation harness, with the
  reason: 90%+ coverage coexisted with 125 candidate false-assurance tests, 21
  of them proven unable to fail.

## [1.4.1] - 2026-08-18

HTJ2K now interoperates. All six HTJ2K rows in the validation gate are
bit-identical to the reference, closing the last gap in the pixel-type by
compression matrix: **all 36 combinations now agree with the OpenEXR reference
under `oiiotool --diff`**, with no excused rows.

### Fixed
- `htj2kCompressFloat` never set `Options.HighThroughput`, so the float path
  emitted a baseline Part 1 codestream under an OpenEXR compression id that
  declares HTJ2K. OpenJPH rejected the result with "Rsiz bit 14 is not set (this
  is not a JPH file)".
- Requires go-jpeg2000 v1.5.0. Earlier versions could not emit a codestream the
  reference accepts: v1.3.0's `EncodeHalf`/`EncodeFloat` ignored
  `HighThroughput` and its NLT segment was written short. Those are fixed
  upstream, and with them the six HTJ2K rows are gated as hard checks rather
  than excused.
- `TestHTJ2KExtractPackets` and `TestHTJ2KBuildPacketIndex` asserted properties
  of go-jpeg2000's former private tile container. Re-anchored to the conforming
  packet model, with the packet count derived from the codestream's own COD
  marker rather than from the container layout.
- The `HTJ2KCompress` block-size parameter is named `blockWidth`, matching what
  it is. Documentation only; the signature's types and arity are unchanged.


### Added
- `ROADMAP.md`, listing what OpenEXR supports that this library does not yet
  verify, with the acceptance standard for each.
- `scripts/mutation/`, a repeatable harness that breaks a codec deliberately and
  records whether the tests notice. Current state: 11 of 20 mutations survive
  the pre-existing tests, and all 15 covered by the added spec-anchored tests
  are killed.
- `scripts/validate.sh` and PXR24 write-side coverage (half and uint
  bit-identical, float within the bound the 24-bit format implies).

## [1.4.0] - 2026-08-17

**Every compression codec now interoperates with the OpenEXR reference
implementation.** B44/B44A and DWAA/DWAB join the codecs fixed in 1.3.0, and
HTJ2K's data race is resolved by the dependency bump.

### Changed
- `go-jpeg2000` raised to v1.3.0, which fixes a data race in its parallel tile
  encoder, brings HTJ2K code-block dimensions into ISO/IEC 15444-1 conformance,
  and hardens its decoder against malformed input. CI now runs `go test -race`
  with no exclusions.

### Deprecated
- `CompressDWAA`, `CompressDWAB`, `DecompressDWAA`, `DecompressDWAB`,
  `DwaCompressor`, `DwaDecompressor` and `DwaChannelData` still exist and still
  compile, but now delegate to `DWACompress` / `DWADecompress`. Their signatures
  carry no channel list, and DWA classifies each channel by name into a
  colour-space-converted triple, an RLE-coded alpha or a lossless passthrough —
  so the old API could only ever describe a single HALF channel, and did not
  produce a codestream any conforming reader could decode. They now do, for that
  one case. Use the new entry points for anything else.

### Fixed
- **DWAA/DWAB now read files written by the OpenEXR reference implementation,
  and write files it reads.** The previous decoder was not a DWA decoder: its
  Huffman stage was a zlib stub, the channel-classification rule length was
  parsed as `uint32` where the format uses `uint16`, and the AC run-length
  coding and block/CSC layouts did not match the specification. All four were
  self-inverse, so round-trip tests passed while nothing OpenEXR produced could
  be decoded. Both directions are now transcriptions of OpenEXR 3.4's
  `internal_dwa_*.h`, verified across a 48-case read sweep and 96 write cases;
  decoding a reference-written file reproduces the reference's own readback to
  within one half-ULP.
- The static Huffman block decoder shared by PIZ and DWA is now factored into
  one implementation (`hufDecompressInto`) rather than duplicated.
- DWA channels with `ySampling != 1` are rejected with a size-mismatch error
  instead of decoding into a differently-shaped image.
- `TestBufferPoolReuse` no longer asserts that `sync.Pool` preserves a buffer's
  contents across `Put`/`Get`, which it is explicitly permitted not to do. The
  test failed roughly one run in five under `-race`, and would have made the new
  race job flaky; it now asserts reuse through the pool's own hit counter.
- **B44/B44A now pass FLOAT and UINT channels through, as OpenEXR does.** These
  channels are stored uncompressed alongside the block-compressed HALF ones.
  Previously the compressor emitted zero bytes for them and the decompressor
  skipped them, leaving zeros — so a mixed-type image lost every non-HALF
  channel in both directions. v1.3.0 refused such images rather than corrupting
  them; they now work. Verified against reference-written mixed-type files:
  FLOAT and UINT channels decode bit-exact, HALF within B44's lossy budget.
- Failure modes in the B44 path that previously produced zeros now return
  errors: `ErrB44Truncated`, `ErrB44DataSize`, `ErrB44BadGeometry`.
- Channels with `ySampling > 1` are rejected by the B44 path with
  `ErrSubsampledChannels` instead of being silently misread. The wider
  subsampling gap is unchanged and still affects the other codecs.

## [1.3.0] - 2026-08-17

**Full codec interoperability with the OpenEXR reference implementation.**
None, RLE, ZIPS, ZIP and PIZ now match `oiiotool` sample for sample in both
directions, verified automatically against reference-written fixtures and the
official ASWF `openexr-images` corpus. This covers the compressions real-world
EXRs actually use — Nuke writes ZIPS by default, OpenImageIO writes ZIP.

Also in this release: a substantially hardened reader, a conformance test suite
built on external ground truth rather than self-comparison, and README examples
that are now compile-checked.

### Upgrading

Files written by earlier versions using ZIP, ZIPS, RLE or PIZ are not readable
by other OpenEXR implementations, and files from other implementations were not
read correctly. Rewriting any affected assets with v1.3.0 produces conforming
output; no API changes are needed to do so.

One behaviour change: **B44/B44A now return an error for FLOAT and UINT
channels** instead of writing them as zeros. Images whose channels are all HALF
are unaffected. Full non-HALF passthrough is landing shortly.

### Fixed
- **ZIP/ZIPS: byte reordering and the predictor ran in the wrong order.** OpenEXR
  reorders bytes into even/odd halves and *then* applies the predictor; the
  inverse order was used on both sides. (#4)
- **ZIP/ZIPS/RLE: the predictor omitted OpenEXR's +128/-128 bias.** (#4)
- **RLE: the control-byte convention was inverted.** A non-negative count is a
  repeat run and a negative count a literal run; the two were swapped. (#4)
- **RLE: the byte-reorder and predictor pre-passes were missing entirely.**
  `ImfRleCompressor` applies the same two pre-passes as `ImfZipCompressor`. (#4)
- **Chunks that do not shrink are now stored uncompressed**, as
  `ImfOutputFile` requires, and readers now detect them by size. Without this a
  small or incompressible chunk produced a file conforming readers silently
  misread as raw pixel data. Applies to scanline, tiled and multi-part writers.
- **PIZ: the Huffman fast-decode table truncated the run-length pseudo-symbol.**
  `HUF_ENCSIZE` is 65537 and the run-length symbol is 65536, which does not fit
  the `uint16` symbol table; it decoded as a literal 0 and desynchronised the
  bitstream at the first run.
- **PIZ: the wavelet mispositioned the left-over column and row.** The pivot was
  recomputed as `nx-p` instead of the reference's post-loop position, which
  differs whenever the dimension has bits set below the current level.
- **PIZ: `wdec14_4` kept full-width intermediates** where the reference truncates
  to 16 bits between stages.

Each of these was self-inverse, so the library round-tripped its own files
correctly while being unable to read or write files any conforming OpenEXR
implementation produces.

- **Files whose chunk offset table was never written are now read.** The table is
  written by `Close`, so an interrupted render — or a caller who never closed the
  writer — leaves it zeroed on otherwise intact data. Such a file previously
  decoded to silent zeroes; it is now recovered by rescanning the chunks, as the
  reference implementation does. Scanline chunks are indexed by their own `y`
  coordinate, which also tolerates chunks stored out of order. This is the
  failure actually reported in #4.
- **Out-of-bounds pointer arithmetic in the strided `Slice` row accessors.** The
  seven non-contiguous read/write loops advanced a pointer one stride past the
  end of the destination after the final element. Never dereferenced, but
  undefined behaviour, and it made `go test -race ./...` abort with a `checkptr`
  failure — so the race suite had never passed.

### Security

Hardening against malformed and hostile files. Each of these turned a value read
straight from a file header into an unbounded allocation or a panic. Several
were fast paths that had dropped a bound their slower twin still had.

- **`ScanlineReader` allocated an unvalidated chunk size.** `readChunkReuse`
  used the packed size from the chunk header directly, so a four-byte field in a
  900-byte file could demand a 2 GiB allocation. `File.ReadChunk` had always
  bounded this; the faster path did not. All such paths now share
  `File.validatePackedSize`.
- **Deep chunk readers allocated unvalidated sample and pixel sizes**, which
  could panic outright on a negative or absurd value.
- **The chunk offset table is bounded by the file size.** A header could declare
  up to 16M chunks — 128 MB of offset table — regardless of how small the file
  actually was. A file of n bytes cannot describe more than n/8 chunks.
- **`AllocateChannels` no longer panics or allocates without limit.** It
  previously divided by a zero sampling factor, indexed `buf[0]` on a zero-size
  channel, and multiplied width by height by pixel size in `int` with no
  overflow or total check. It now validates everything before allocating and
  caps the total at `DefaultAllocationLimit`.
- **`ScanlineReader`'s chunk buffer hint no longer overflows** on a header
  declaring an enormous width and channel count.

### Added
- `AllocateChannelsLimit`, an explicit-ceiling form of `AllocateChannels` that
  reports why it refused rather than degrading silently.

- `exr/testdata/conformance/`: EXR files written by the OpenEXR reference
  implementation with golden pixel values from that same implementation, plus
  `scripts/gen-conformance-testdata.sh` to regenerate them. The generator fails
  if a codec's fixture did not actually compress, so a fixture cannot silently
  degrade into an untested store-raw case.
- Exact-value tests against the official ASWF `openexr-images` corpus, fetched by
  `testdata/download.sh` with digests in `exr/testdata/openexr_images.golden`
  (`scripts/gen-reference-goldens.py`).
- Spec-anchored tests for the predictor, the byte reorder and the wavelet,
  asserting against independent transcriptions of the OpenEXR reference rather
  than against other implementations in this repository.

### Documentation
- **The three README code examples did not compile.** All of them referenced
  symbols that do not exist (`exr.NewHeader(w, h)`, `exr.NewWriter(path, ...)`,
  `exr.HalfFromFloat32`, `RGBAInputFile.ReadPixels`), and an entire "Options"
  section documented a functional-options API that was never implemented. They
  are rewritten against the real API and are now compile-checked by
  `readme_example_test.go`, so the next drift breaks the build.
- The compression support matrix now states what the conformance suite actually
  covers, per codec and per direction, rather than implying everything is
  verified. `docs/FEATURE_PARITY.md` no longer claims 100% parity without
  distinguishing "implemented" from "verified interoperable".
- New `docs/CONFORMANCE.md` records the compatibility rules this library follows
  (correctness first, strict on output, lenient on input) and why round-trip
  tests are not sufficient for a codec.

### Known issues

These are being closed in follow-up work; they are recorded here rather than
implied away.

- **HTJ2K encoding has a data race in the `go-jpeg2000` v1.2.1 dependency.** Its
  parallel tile encoder shares one `*T1` across goroutines
  (`entropy.(*T1).EncodeFast5` writes while `entropy.(*T1).TruncationPoints`
  reads), so any HTJ2K encode can trip the race detector. No go-openexr code is
  involved and every other package is race-clean; CI runs `-race` with HTJ2K
  skipped until the dependency is fixed.
- **DWAA/DWAB cannot read files written by other implementations.** The DWA
  static-Huffman decoder is still a zlib fallback. See the support matrix in the
  README.
- **B44/B44A now refuse FLOAT and UINT channels** rather than writing them as
  zeros. OpenEXR stores such channels uncompressed alongside the compressed HALF
  ones; that is not implemented here, and silently zeroing them was worse than
  refusing. Images whose channels are all HALF are unaffected.
- **HTJ2K silently decodes HALF channels to all zeros.** FLOAT channels
  round-trip exactly; HALF produces a black image with no error. Measured on a
  64x40 three-channel gradient: 0 of 2560 samples non-zero. Neither case can be
  verified against the reference implementation — OpenImageIO 3.1.16 can neither
  write an HTJ2K EXR nor read one this library produces — so HTJ2K has no
  interoperability coverage at all, and no fuzz target.

### Changed
- Predictor and byte-reorder call sites across scanline, tiled, deep and
  multi-part now route through the shared `predictor.ReconstructBytes` /
  `DeconstructBytes` helpers instead of repeating the pipeline inline.
- `RLEDecompress` delegates to `RLEDecompressTo`; the two copies had drifted.

## [1.2.1] - 2026-02-28

### Fixed
- Removed a local `replace` directive that made the published module
  unbuildable for consumers, and corrected gofmt in `compression/huffman.go`.

## [1.2.0] - 2026-02-28

### Added
- HTJ2K compression of FLOAT (32-bit) channels via `jpeg2000.EncodeFloat`
- HTJ2K decompression of FLOAT channels via `jpeg2000.DecodeFloat`
- Mixed FLOAT/non-FLOAT channel validation with clear error message
- Progressive HTJ2K decode API and float image output
- Channel-aware PIZ compress/decompress matching C++ OpenEXR layout
- Strided 2D Haar wavelet for PIZ float/uint channel support
- Float32 PIZ roundtrip and C++ interop tests

### Fixed
- Huffman canonical code assignment to match OpenEXR C++ algorithm
- All go vet findings (unsafe.Pointer arithmetic, WriteByte signature, ARM64 frame size)
- All staticcheck findings (sync.Pool pointer wrapping, unused types, constant types)

### Changed
- `HTJ2KCompress` now routes FLOAT channels through `EncodeFloat` path
- `HTJ2KDecompress` now routes FLOAT channels through `DecodeFloat` path
- Updated go-jpeg2000 dependency to v1.2.1

## [1.0.7] - 2026-02-16

### Fixed
- Scanline decoder crash on non-zero origin data windows (fixes #2)

## [1.0.6] - 2026-02-16

### Fixed
- `ReadChunk` EOF on multipart EXR files by handling 4-byte part number prefix
- Added regression test for multipart ReadChunk roundtrip

## [1.0.5] - 2026-01-13

### Fixed
- LICENSE file format to match official Apache 2.0 for pkg.go.dev detection

## [1.0.4] - 2026-01-13

### Fixed
- Nil pointer dereference in ScanlineReader/TiledReader
- DWA decompressor slice bounds vulnerability
- Zero sampling and data window dimension validation
- Unknown pixel type validation in readers

### Added
- Fuzz corpus and fuzzing scripts for regression testing
- Security section in README

## [1.0.3] - 2026-01-11

### Added

- GitHub Actions CI workflow for automated testing
- CI runs on Go 1.23, 1.24 across Linux, macOS, and Windows
- Format checking with gofmt

### Changed

- Minimum Go version is now 1.23 (required by dependencies)

## [1.0.2] - 2026-01-11

### Changed

- Improved test coverage to 90%+ across all packages
- Added comprehensive tests for HTJ2K compression
- Added tests for error paths and edge cases

## [1.0.1] - 2026-01-11

### Fixed

- Corrected author name in NOTICE file

## [1.0.0] - 2026-01-11

### Added

- Pure Go implementation of OpenEXR file format (version 2.x)
- Complete format support: scanline, tiled, multipart, deep data
- All compression methods: None, RLE, ZIP, ZIPS, PIZ, PXR24, B44, B44A, DWAA, DWAB
- HTJ2K compression support via go-jpeg2000
- IEEE-754 half-precision float type with SIMD batch operations
- Multi-view stereo and environment map support
- Mipmap and ripmap tiled images
- Cryptomatte ID manifest parsing (exrid package)
- ACES color workflow utilities
- Zero-copy memory-mapped file reading
- SIMD-optimized paths for ARM64 NEON and AMD64 SSE2
- Parallel chunk processing with configurable grain size
- Command-line tools: exrinfo, exrheader, exrcheck, exrmaketiled, and more
- CODE_OF_CONDUCT.md, CONTRIBUTING.md, SECURITY.md documentation

### Performance

- ARM64 NEON SIMD for B44 compression primitives
- AMD64 SSE2 vectorized shift operations
- Parallel scanline/tile compression and decompression
- Object pooling for reduced allocations
- Optimized predictor and interleave operations
