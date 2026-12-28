#!/usr/bin/env bash
#
# Regenerates the parts of exr/testdata/ that come from the OpenEXR reference
# implementation but are not OpenEXR's own test files, and the values the
# reference reads from all of them. (exr/testdata/conformance/ has its own
# generator, scripts/gen-conformance-testdata.sh.)
#
# Most .exr files directly under exr/testdata/ are byte-for-byte files of the
# OpenEXR project. Three were once written by an early version of this library,
# whose codecs were wrong, and were not what they claimed to be: two could not
# be decoded by anything, and the third decoded without an error, in the
# reference too, to noise. This script writes their replacements:
#
#   comp_rle.exr, comp_piz.exr   comp_none.exr recompressed by exrmetrics
#   tiled.exr                    a 60x57 gradient in 20x20 ZIP tiles, oiiotool
#
# and records what the reference decodes:
#
#   reference_hashes.golden      oiiotool --hash of every part of every file
#                                with a lossless codec, flat data and no
#                                subsampling
#   comp_dwa?_v2.golden          a 32x32 crop of its decode of each DWA file
#
# Requires: exrmetrics (OpenEXR), oiiotool (OpenImageIO).
# Run from the repository root.

set -euo pipefail

DIR=exr/testdata

for tool in exrmetrics oiiotool; do
	if ! command -v "$tool" >/dev/null 2>&1; then
		echo "$tool not found; install OpenEXR and OpenImageIO" >&2
		exit 1
	fi
done

# hash_of prints the reference's SHA-1 of a single-part file's samples, and
# fails if it cannot decode them all.
hash_of() {
	local out
	out=$(oiiotool --hash "$1")
	sed -n 's/^ *SHA-1: \([0-9A-F]\{40\}\)$/\1/p' <<<"$out" | grep .
}

# The control for a recompressed file: the reference must read the same samples
# from it as from its source.
source_hash=$(hash_of "$DIR/comp_none.exr")
for c in rle piz; do
	exrmetrics --convert -z "$c" "$DIR/comp_none.exr" -o "$DIR/comp_$c.exr"
	new_hash=$(hash_of "$DIR/comp_$c.exr")
	if [ "$new_hash" != "$source_hash" ]; then
		echo "FATAL: comp_$c.exr hashes to $new_hash, comp_none.exr to $source_hash" >&2
		exit 1
	fi
	echo "  comp_$c.exr $new_hash"
done

# R = x/59, G = y/56, B = (x+y)/115: 0.51304348 is 59/115 and 0.48695652 is
# 56/115. The tests rely on R and G being that.
oiiotool --pattern "fill:topleft=0,0,0:topright=1,0,0.5130434782608696:bottomleft=0,1,0.48695652173913045:bottomright=1,1,1" \
	60x57 3 --chnames R,G,B -d half --compression zip --tile 20 20 -o "$DIR/tiled.exr"

# One line per part: file, part number, channels in hashing order, SHA-1.
{
	echo "# What the OpenEXR reference reads from the files in this directory."
	echo "# Written by scripts/gen-reference-testdata.sh. Do not hand-edit."
	echo "#"
	echo "# format: <file> <part> <channels,comma-separated> <sha1 of the native samples>"
	for f in comp_none comp_rle comp_zips comp_zip comp_piz tiled sample multipart.0001; do
		oiiotool -a --info -v --hash "$DIR/$f.exr" | awk -v file="$f.exr" '
			/^ *SHA-1:/ { sum = $2 }
			/^ *channel list:/ {
				sub(/^ *channel list: */, ""); gsub(/ \([a-z0-9]+\)/, ""); gsub(/, /, ",")
				chans = $0
			}
			sum != "" && chans != "" { print file, part++, chans, sum; sum = ""; chans = "" }'
	done
} >"$DIR/reference_hashes.golden"

# DWA is lossy and its decoders may round differently in the last place, so a
# hash is the wrong tool. A crop across y=256, where both DWAA and DWAB start a
# new chunk, keeps the transcript small.
scratch=$(mktemp -d)
for c in dwaa dwab; do
	oiiotool "$DIR/comp_${c}_v2.exr" --cut 32x32+280+240 --compression none -o "$scratch/$c.exr"
	{
		oiiotool --info -v "$scratch/$c.exr" | grep "channel list:"
		oiiotool --dumpdata "$scratch/$c.exr" | grep "Pixel ("
	} >"$DIR/comp_${c}_v2.golden"
done

cat "$DIR/reference_hashes.golden"
