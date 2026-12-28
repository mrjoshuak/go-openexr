#!/usr/bin/env bash
# run.sh checks the Huffman reference vectors against OpenEXR's own decoders.
#
#   scripts/hufref/run.sh [-v] [TAG | /path/to/internal_huf.c]
#
# The vectors are the Huffman blocks in compression/huffman_reference_test.go
# and the test files beside it. Each records what the reference's two decoders
# do with it, and the Go tests hold this library's decoder to an outcome chosen
# from that. Go tests cannot call C, so this script is what keeps the record
# honest: it compiles the reference's internal_huf.c as it is, runs every
# vector through fasthuf_decode and hufDecode, and fails if either does
# something other than what the vector says.
#
# With no argument the file is fetched from the OpenEXR tag the conformance
# gate builds (.github/workflows/ci.yml). A tag fetches that tag's file; a path
# uses a file already on disk. -v prints one line per vector with what each
# decoder returned and why.
#
# Nothing is written into the repository. The scratch directory is left for
# the system to clear.
set -euo pipefail

TAG_DEFAULT="v3.4.0"
URL="https://raw.githubusercontent.com/AcademySoftwareFoundation/openexr"

verbose=0
if [ "${1:-}" = "-v" ]; then
    verbose=1
    shift
fi
source_arg="${1:-$TAG_DEFAULT}"

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
WORK="$(mktemp -d -t hufref)"

# The reference file goes into a directory of its own: it includes its
# neighbours by name, and beside the real ones the compiler would find those
# instead of the stand-ins in stubs/.
mkdir "$WORK/src"
if [ -f "$source_arg" ]; then
    cp "$source_arg" "$WORK/src/internal_huf.c"
    echo "reference: $source_arg"
else
    curl -fsSL -o "$WORK/src/internal_huf.c" \
        "$URL/$source_arg/src/lib/OpenEXRCore/internal_huf.c"
    echo "reference: OpenEXR $source_arg, src/lib/OpenEXRCore/internal_huf.c"
fi

CC="${CC:-cc}"
for fast in 1 0; do
    "$CC" -std=c11 -O2 -Wall -Wextra -I "$HERE/stubs" -I "$HERE" \
        -DHUFREF_FAST="$fast" \
        -DHUFREF_SOURCE="\"$WORK/src/internal_huf.c\"" \
        -c "$HERE/refunit.c" -o "$WORK/ref$fast.o"
done
"$CC" -std=c11 -O2 -Wall -Wextra -I "$HERE" -c "$HERE/hufref.c" -o "$WORK/main.o"
"$CC" "$WORK/ref1.o" "$WORK/ref0.o" "$WORK/main.o" -lm -o "$WORK/hufref"

(cd "$REPO" && go test ./compression -run '^TestHufReferenceVectors$' -count=1 \
    -hufref.dump="$WORK/vectors.tsv" >/dev/null)

status=0
"$WORK/hufref" -check <"$WORK/vectors.tsv" >"$WORK/results.tsv" || status=$?

if [ "$verbose" = 1 ]; then
    awk -F '\t' '{
        printf "%s\n  fast: %s\n  slow: %s\n", $1, $6, $7
    }' "$WORK/results.tsv"
fi
echo "results: $WORK/results.tsv"
exit "$status"
