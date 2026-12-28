# hufref

Runs Huffman blocks through the OpenEXR reference's own decoders, so that what
this library's decoder accepts and refuses is decided from what the reference
does and not from a reading of its source.

```bash
scripts/hufref/run.sh            # the OpenEXR tag the conformance gate builds
scripts/hufref/run.sh v3.5.5     # another tag
scripts/hufref/run.sh -v /path/to/internal_huf.c
```

It needs a C compiler, `curl` when it has to fetch the reference file, and Go.
It exits non-zero if a decoder does something other than what is on record.

## What it checks

The blocks are the vectors in `compression/huffman_reference_test.go` and the
test files beside it. Each carries two verdicts, one per reference decoder, and
the outcome this library's decoder is held to. The Go tests check the outcome.
They cannot check the verdicts, because CI does not build C, so `run.sh` does:
it dumps the vectors (`go test ./compression -run TestHufReferenceVectors
-hufref.dump=FILE`), decodes each with the reference, and compares.

After adding or changing a vector, run it. A verdict that was written down from
reading the C and never run is the thing this directory exists to prevent.

## The two decoders

`internal_huf_decompress` chooses between them:

| Decoder          | Takes                                                        |
| ---------------- | ------------------------------------------------------------ |
| `fasthuf_decode` | blocks of more than 128 bits, where `fasthuf_decode_enabled` |
| `hufDecode`      | everything else                                              |

`fasthuf_decode_enabled` is decided when the library is compiled, from the
compiler and the target and nothing else: 1 for Apple clang on any
architecture, and for GCC, clang, ICC and MSVC on x86 and x86-64 (GCC on
Elbrus as well); 0 otherwise.
An arm64 Linux build of OpenEXR therefore never runs the fast decoder, and a
block of 128 bits or fewer never reaches it anywhere.

The two disagree on malformed input, which is why a verdict is recorded for
each. `refunit.c` is compiled twice, with the macros that function tests set
both ways, so both builds of the entry point can be run on any host; the
harness also calls each branch directly and reports a fault in itself if the
entry point does not match the branch it should have taken.

## Layout

| File        | What it is                                                             |
| ----------- | ---------------------------------------------------------------------- |
| `run.sh`    | fetches the reference file, builds, dumps the vectors, checks them     |
| `refunit.c` | includes `internal_huf.c` unmodified and exposes its static functions  |
| `hufref.c`  | reads vectors, runs them, prints and checks verdicts                   |
| `stubs/`    | the few declarations the reference file takes from the rest of OpenEXR |

The reference's source is not kept here. `run.sh` fetches
`src/lib/OpenEXRCore/internal_huf.c` from
<https://github.com/AcademySoftwareFoundation/openexr> at the tag asked for.

## Versions run

The verdicts on record were produced with OpenEXR v3.5.5 and v3.4.0, the tag
the conformance gate builds, on arm64 macOS with Apple clang. `internal_huf.c`
differs between those two tags only in how it validates the size of the scratch
buffer its caller passes, which no vector reaches.

## Reading the output

One line per vector in the results file, tab separated: the vector's name, the
fast decoder's verdict, hufDecode's verdict, the entry point built with the
fast decoder and without it, and for each decoder the call that produced its
result and any message it gave. A verdict is `na` (not run), `err`, or `ok:`
followed by the values written, four hex digits each.

Every decode runs twice, with the memory after the block filled with 0x00 and
then with 0xff. A verdict that differs between the two was read from outside
the block and is reported as `unstable`.
