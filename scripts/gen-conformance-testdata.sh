#!/usr/bin/env bash
#
# Regenerates the external-ground-truth conformance corpus in
# exr/testdata/conformance/.
#
# Every .exr in that directory is written by the OpenEXR reference
# implementation (via OpenImageIO's oiiotool), and every .golden file holds the
# pixel values that same implementation reads back from it. Nothing here is
# produced by go-openexr. That is the entire point: a fixture this library
# generated would encode any bug this library has as the expected answer, which
# is how an inverted RLE convention and a missing predictor bias once survived a
# fully green test suite.
#
# One golden per (pattern, pixel type) is shared by every compression of that
# combination, since they must all decode to identical pixels. The script
# verifies that before writing the golden.
#
# Requires: oiiotool (brew install openimageio), and exrmaketiled and exrmetrics
# (brew install openexr), version 3.4 or later, for the tiled files with levels
# and the HTJ2K files. 3.4 is the first release with HTJ2K. The subsampled files
# also need exrmultipart (OpenEXR), python3, and a C++ compiler with pkg-config
# and OpenEXR's development files, to build scripts/exrpartdump.
# Run from the repository root.

set -euo pipefail

OUT=exr/testdata/conformance
rm -rf "$OUT"
mkdir -p "$OUT"

if ! command -v oiiotool >/dev/null 2>&1; then
	echo "oiiotool not found; install OpenImageIO to regenerate the corpus" >&2
	exit 1
fi
if ! command -v exrmaketiled >/dev/null 2>&1 || ! command -v exrmetrics >/dev/null 2>&1; then
	echo "exrmaketiled or exrmetrics not found; install OpenEXR to regenerate the corpus" >&2
	exit 1
fi
case "$(exrmetrics --help 2>&1)" in
*htj2k32*) ;;
*)
	echo "this exrmetrics cannot write HTJ2K; install OpenEXR 3.4 or later" >&2
	exit 1
	;;
esac
if ! command -v exrmultipart >/dev/null 2>&1 || ! command -v python3 >/dev/null 2>&1 ||
	! command -v c++ >/dev/null 2>&1 || ! command -v pkg-config >/dev/null 2>&1 ||
	! pkg-config --exists OpenEXR; then
	echo "exrmultipart, python3, c++ or OpenEXR's development files not found;" \
		"the subsampled fixtures need them" >&2
	exit 1
fi

# A smooth 4-corner gradient. Every pixel differs from its neighbours, so a
# stride or offset error cannot hide the way it can in constant-colour data,
# and the data still compresses, exercising the real compressed path.
GRADIENT="fill:topleft=0,0,0,1:topright=1,0,0.25,1:bottomleft=0,1,0.5,1:bottomright=1,1,0.75,1"

# Uniform noise is incompressible, so every codec's output grows rather than
# shrinks. That forces OpenEXR's "store the chunk raw instead" rule, which is a
# distinct code path in both the reader and the writer.
NOISE="noise:type=uniform:min=0:max=1:seed=7"

COMPRESSIONS="none rle zip zips piz"

# emit_group writes one .exr per compression plus a single shared .golden.
#
# $5 says whether the payload is expected to compress. For the gradient groups
# it is "shrink", and the script fails if a codec's file is not meaningfully
# smaller than the uncompressed one — otherwise the reference implementation
# would have stored the chunk raw, the codec would never run during the test,
# and the fixture would silently assert nothing. That trap is what let PIZ stay
# broken: at small sizes its fixtures were all stored raw.
emit_group() {
	local group=$1 pattern=$2 depth=$3 dims=$4 expect=$5
	local first="" name none_size this_size

	for c in $COMPRESSIONS; do
		name="${group}_${c}"
		oiiotool --pattern "$pattern" "$dims" 4 \
			-d "$depth" --compression "$c" \
			-o "$OUT/$name.exr"

		# Ground truth: the reference implementation reading its own file.
		# The "channel list:" line records the order the values are printed in,
		# so the test never has to assume it.
		{
			oiiotool --info -v "$OUT/$name.exr" | grep "channel list:"
			oiiotool --dumpdata "$OUT/$name.exr" | tail -n +2
		} >"$OUT/$name.tmp"

		if [ -z "$first" ]; then
			first="$OUT/$name.tmp"
		elif ! cmp -s "$first" "$OUT/$name.tmp"; then
			echo "FATAL: $name decodes differently from ${group}_none" >&2
			exit 1
		fi
	done

	if [ "$expect" = shrink ]; then
		none_size=$(wc -c <"$OUT/${group}_none.exr")
		for c in $COMPRESSIONS; do
			[ "$c" = none ] && continue
			this_size=$(wc -c <"$OUT/${group}_${c}.exr")
			if [ "$this_size" -ge "$none_size" ]; then
				echo "FATAL: ${group}_${c}.exr ($this_size b) did not shrink below" \
					"${group}_none.exr ($none_size b); the chunk was stored raw and" \
					"the $c codec would never run. Use a larger image." >&2
				exit 1
			fi
		done
	fi

	mv "$first" "$OUT/$group.golden"
	rm -f "$OUT"/${group}_*.tmp
	echo "  $group ($dims $depth, $expect)"
}

# 71x40 is deliberately awkward: taller than ZIP's 16-scanline chunk and PIZ's
# 32-scanline chunk so files span several chunks, and a multiple of neither, so
# the final chunk is partial. It is also large enough that a 32-bit gradient
# genuinely compresses.
echo "generating gradient fixtures (codecs must actually compress)"
emit_group grad_half "$GRADIENT" half 71x40 shrink
emit_group grad_float "$GRADIENT" float 71x40 shrink
emit_group grad_uint "$GRADIENT" uint32 71x40 shrink

# Small on purpose: the store-raw path triggers regardless of size, so there is
# no reason to carry large incompressible fixtures in the repository.
echo "generating incompressible fixtures (exercise the store-raw path)"
emit_group noise_half "$NOISE" half 21x19 grow
emit_group noise_float "$NOISE" float 21x19 grow

# Mixed-pixel-type images: three HALF channels, one FLOAT, one UINT.
#
# These are the fixtures for B44's passthrough. B44 compresses HALF channels in
# 4x4 blocks and stores FLOAT and UINT channels uncompressed, one contiguous run
# per channel; a decoder that does not consume those runs at the right offsets
# loses them entirely. go-openexr used to emit zeroes for them, in both
# directions, and nothing noticed for years.
#
# B44 is lossy for HALF, so a compressed fixture cannot share a golden with its
# uncompressed twin the way the groups above do. It can share one with another
# compression of the same data when the reference reads both identically, and
# the cmp checks below verify that rather than assuming it.
MIXED_RGB="fill:topleft=0,0,0:topright=1,0,0.25:bottomleft=0,1,0.5:bottomright=1,1,0.75"
MIXED_FLAT="constant:color=0.5,0.25,0.75"
MIXED_Z="fill:topleft=0.123456:topright=98765.4321:bottomleft=-3.14159265:bottomright=0.0009765625"
MIXED_ID="fill:topleft=0.1:topright=0.9:bottomleft=0.4:bottomright=0.6"

# emit_mixed writes one mixed-type fixture and its transcript.
emit_mixed() {
	local name=$1 rgb=$2 dims=$3 comp=$4

	oiiotool \
		--pattern "$rgb" "$dims" 3 --chnames R,G,B \
		--pattern "$MIXED_Z" "$dims" 1 --chnames Z --chappend \
		--pattern "$MIXED_ID" "$dims" 1 --chnames id --chappend \
		-d R=half -d G=half -d B=half -d Z=float -d id=uint \
		--compression "$comp" -o "$OUT/$name.exr"

	{
		oiiotool --info -v "$OUT/$name.exr" | grep "channel list:"
		oiiotool --dumpdata "$OUT/$name.exr" | tail -n +2
	} >"$OUT/$name.tmp"
}

# require_shrink fails if a lossy fixture is not smaller than its uncompressed
# twin, which would mean the chunk was stored raw and the codec never ran.
require_shrink() {
	local lossy=$1 none=$2 a b
	a=$(wc -c <"$OUT/$lossy.exr")
	b=$(wc -c <"$OUT/$none.exr")
	if [ "$a" -ge "$b" ]; then
		echo "FATAL: $lossy.exr ($a b) did not shrink below $none.exr ($b b);" \
			"the chunk was stored raw and the codec would never run." >&2
		exit 1
	fi
}

# 21x35 is a multiple of 4 in neither axis, so the 4x4 blocks pad at both edges,
# and it is taller than B44's 32-scanline chunk, so the FLOAT and UINT runs sit
# at offsets that only correct per-chunk block accounting can predict.
echo "generating mixed pixel-type fixtures (B44 passthrough of FLOAT/UINT)"
emit_mixed mixed_none "$MIXED_RGB" 21x35 none
emit_mixed mixed_b44 "$MIXED_RGB" 21x35 b44
emit_mixed mixed_b44a "$MIXED_RGB" 21x35 b44a
require_shrink mixed_b44 mixed_none
require_shrink mixed_b44a mixed_none
mv "$OUT/mixed_none.tmp" "$OUT/mixed_none.golden"
if ! cmp -s "$OUT/mixed_b44.tmp" "$OUT/mixed_b44a.tmp"; then
	echo "FATAL: mixed_b44a decodes differently from mixed_b44; give it its own golden" >&2
	exit 1
fi
mv "$OUT/mixed_b44.tmp" "$OUT/mixed_b44.golden"
rm -f "$OUT/mixed_b44a.tmp"
echo "  mixed (21x35 half+float+uint)"

# The same idea with constant HALF channels, for B44A. A flat 4x4 block encodes
# to 3 bytes instead of 14, so the HALF runs are shorter than the block count
# alone would suggest and the FLOAT and UINT runs that follow them move. A
# decoder that assumes a fixed block size reads the passthrough at the wrong
# offset, which the gradient fixtures above cannot catch. Flat blocks are exact,
# so this pair shares one golden — again, verified rather than assumed.
echo "generating flat-field fixtures (B44A 3-byte blocks before the passthrough)"
emit_mixed flat_none "$MIXED_FLAT" 13x9 none
emit_mixed flat_b44a "$MIXED_FLAT" 13x9 b44a
require_shrink flat_b44a flat_none
if ! cmp -s "$OUT/flat_none.tmp" "$OUT/flat_b44a.tmp"; then
	echo "FATAL: flat_b44a is not an exact encoding of flat_none; give it its own golden" >&2
	exit 1
fi
mv "$OUT/flat_none.tmp" "$OUT/flat.golden"
rm -f "$OUT/flat_b44a.tmp"
echo "  flat (13x9 constant half + float/uint)"

# emit_lossy writes one DWA fixture and its own golden.
#
# DWA cannot share a group's golden the way the lossless codecs do: the values
# the reference implementation reads back out of a DWA file are not the values
# it read out of the uncompressed one. So each fixture carries the reference's
# own view of itself, and the test asserts against that rather than against the
# original pattern. Anything else would be measuring DWA's loss instead of this
# library's agreement with the reference.
emit_lossy() {
	local name=$1 pattern=$2 depth=$3 dims=$4 comp=$5 chnames=$6
	local none_size this_size

	oiiotool --pattern "$pattern" "$dims" 4 \
		-d "$depth" --chnames "$chnames" --compression "$comp" \
		-o "$OUT/$name.exr"

	{
		oiiotool --info -v "$OUT/$name.exr" | grep "channel list:"
		oiiotool --dumpdata "$OUT/$name.exr" | tail -n +2
	} >"$OUT/$name.golden"

	# Same trap as above: a fixture that did not shrink was stored raw and the
	# codec under test would never run.
	oiiotool --pattern "$pattern" "$dims" 4 \
		-d "$depth" --chnames "$chnames" --compression none \
		-o "$OUT/$name.none.tmp.exr"
	none_size=$(wc -c <"$OUT/$name.none.tmp.exr")
	this_size=$(wc -c <"$OUT/$name.exr")
	rm -f "$OUT/$name.none.tmp.exr"
	if [ "$this_size" -ge "$none_size" ]; then
		echo "FATAL: $name.exr ($this_size b) did not shrink below uncompressed" \
			"($none_size b); the chunk was stored raw and DWA would never run." >&2
		exit 1
	fi
	echo "  $name ($dims $depth $comp $chnames)"
}

# 35x40 keeps the goldens small while still being awkward for DWA: 35 columns
# leave a partial 8x8 block on the right, 40 rows are five full block rows, and
# 40 scanlines span two DWAA chunks (32 + 8) but only one DWAB chunk.
#
# The channel sets cover all three of DWA's schemes. R,G,B,A puts R, G and B
# through the colour space conversion and A through the lossless RLE path;
# R,G,B,Z leaves Z to the lossless deflate path, since no rule names it.
echo "generating DWA fixtures (lossy: each carries its own golden)"
emit_lossy grad_half_dwaa "$GRADIENT" half 35x40 dwaa R,G,B,A
emit_lossy grad_half_dwab "$GRADIENT" half 35x40 dwab R,G,B,A
emit_lossy grad_float_dwaa "$GRADIENT" float 35x40 dwaa R,G,B,A
emit_lossy grad_float_dwab "$GRADIENT" float 35x40 dwab R,G,B,A
emit_lossy gradz_half_dwaa "$GRADIENT" half 35x40 dwaa R,G,B,Z
emit_lossy noise_half_dwaa "$NOISE" half 35x40 dwaa R,G,B,A

# A chunk whose Huffman codes are long.
#
# Every fixture above is small, and a small chunk has short codes: a block's
# longest code grows with the logarithm of its sample count, and with how
# unevenly its values are spread. A decoder keeps a word or two of input in
# hand and refills as it goes, and a code longer than what one refill leaves in
# hand is the case that tells a correct refill from a nearly correct one. This
# library's refilled once, could come up short of the next code with input
# still unread, and then returned the chunk as decoded with most of it never
# written (issue 8). No fixture here had a code long enough to get there.
#
# Three noise channels a decade apart and a constant one give the wavelet
# coefficients that spread, and 3072x32 is a single PIZ chunk of 393,216
# samples. Smaller images made the same way did not reach the defect.
#
# A --dumpdata transcript of that would be megabytes, so the golden is the
# reference's own SHA-1 of the samples it decodes (oiiotool --hash): the
# file's native halfs, pixel by pixel, in the order of the "channel list:"
# line. The control is run first: the reference must hash the PIZ file and an
# uncompressed rewrite of it identically, or it is the oracle that is broken.
#
# Nothing in this script can tell whether a regenerated file still has codes
# long enough to matter; a different oiiotool may draw different noise.
# `scripts/mutation/run.py --id huffman-refill-once` holds that: it puts the
# defect back and requires the test on this fixture to fail.
emit_long_codes() {
	local name=$1 dims=3072x32
	local scratch a b none_size this_size
	scratch=$(mktemp -d)

	oiiotool \
		--pattern "noise:type=gaussian:mean=0.5:stddev=0.001:seed=4" "$dims" 1 \
		--pattern "noise:type=gaussian:mean=0.5:stddev=0.01:seed=14" "$dims" 1 --chappend \
		--pattern "noise:type=gaussian:mean=0.5:stddev=0.1:seed=24" "$dims" 1 --chappend \
		--pattern "constant:color=1" "$dims" 1 --chappend \
		--chnames R,G,B,A -d half --compression piz -o "$OUT/$name.exr"
	oiiotool "$OUT/$name.exr" --compression none -o "$scratch/none.exr"

	a=$(oiiotool --hash "$OUT/$name.exr" | grep "SHA-1:")
	b=$(oiiotool --hash "$scratch/none.exr" | grep "SHA-1:")
	if [ -z "$a" ] || [ "$a" != "$b" ]; then
		echo "FATAL: the reference hashes $name.exr and its uncompressed rewrite" \
			"differently ('$a' and '$b'); the oracle is not usable." >&2
		exit 1
	fi

	none_size=$(wc -c <"$scratch/none.exr")
	this_size=$(wc -c <"$OUT/$name.exr")
	if [ "$this_size" -ge "$none_size" ]; then
		echo "FATAL: $name.exr ($this_size b) did not shrink below uncompressed" \
			"($none_size b); the chunk was stored raw and PIZ would never run." >&2
		exit 1
	fi

	{
		oiiotool --info -v "$OUT/$name.exr" | grep "channel list:"
		echo "$a"
	} >"$OUT/$name.sha1"
	echo "  $name ($dims half piz, hashed by the reference)"
}

echo "generating the long-code fixture (PIZ codes past one refill)"
emit_long_codes longcodes_half_piz

# Tiled files with more than one level, in both rounding modes.
#
# An odd level is halved up or down as the header's rounding mode says, so a
# tool that assumes one mode has the size of every later level wrong in the
# other. 35x27 is odd in both axes and halves to odd sizes again, and 16x16
# tiles leave a partial tile at the right and bottom of the first two levels.
# The last levels are a few pixels, which no codec shrinks, so each file holds
# chunks stored raw as well as coded ones.
#
# There is no golden: these hold cmd/exrcheck, which reports on chunks and not
# on pixels. The control is that the reference decodes every level: an
# uncompressed rewrite of the ZIP file and one of the PIZ file must be the same
# bytes. (oiiotool --hash cannot do this part: it reads only the first level.)
emit_levels() {
	local name=$1 mode=$2 rounding=$3
	local scratch c none_size this_size
	scratch=$(mktemp -d)

	oiiotool --pattern "$MIXED_RGB" 35x27 3 -d half --compression none -o "$scratch/src.exr"
	for c in none zip piz; do
		exrmaketiled "$mode" "$rounding" -t 16 16 -z "$c" "$scratch/src.exr" "$scratch/$c.exr"
		exrmetrics --convert -z none "$scratch/$c.exr" -o "$scratch/$c.plain.exr" >/dev/null
	done

	none_size=$(wc -c <"$scratch/none.exr")
	for c in zip piz; do
		if ! cmp -s "$scratch/none.plain.exr" "$scratch/$c.plain.exr"; then
			echo "FATAL: the reference decodes ${name}_$c.exr differently from its" \
				"uncompressed twin; the oracle is not usable." >&2
			exit 1
		fi
		this_size=$(wc -c <"$scratch/$c.exr")
		if [ "$this_size" -ge "$none_size" ]; then
			echo "FATAL: ${name}_$c.exr ($this_size b) did not shrink below uncompressed" \
				"($none_size b); the chunks were stored raw and $c would never run." >&2
			exit 1
		fi
		cp "$scratch/$c.exr" "$OUT/${name}_$c.exr"
	done
	echo "  $name (35x27 half, 16x16 tiles, $mode $rounding)"
}

echo "generating tiled fixtures with levels (both rounding modes)"
emit_levels tiled_mip_down -m -d
emit_levels tiled_mip_up -m -u
emit_levels tiled_rip_down -r -d
emit_levels tiled_rip_up -r -u

# The two HTJ2K compressions, for cmd/exrcheck, which reports on chunks and not
# on pixels. 71x40 is one chunk at 256 rows and two at 32, the second partial.
#
# exrmetrics writes them, because whether oiiotool can depends on how it was
# built. The control is that the reference decodes what it wrote: uncompressed
# rewrites of the HTJ2K file and of its source must be the same bytes.
emit_htj2k() {
	local comp=$1 src=$2 name=$3
	local scratch none_size this_size
	scratch=$(mktemp -d)

	exrmetrics --convert -z "$comp" "$src" -o "$OUT/$name.exr" >/dev/null
	exrmetrics --convert -z none "$src" -o "$scratch/src.exr" >/dev/null
	exrmetrics --convert -z none "$OUT/$name.exr" -o "$scratch/back.exr" >/dev/null
	if ! cmp -s "$scratch/src.exr" "$scratch/back.exr"; then
		echo "FATAL: the reference decodes $name.exr differently from its source;" \
			"the oracle is not usable." >&2
		exit 1
	fi

	none_size=$(wc -c <"$src")
	this_size=$(wc -c <"$OUT/$name.exr")
	if [ "$this_size" -ge "$none_size" ]; then
		echo "FATAL: $name.exr ($this_size b) did not shrink below its source" \
			"($none_size b); the chunks were stored raw." >&2
		exit 1
	fi
	echo "  $name"
}

echo "generating HTJ2K fixtures"
emit_htj2k htj2k256 "$OUT/grad_half_none.exr" grad_half_htj2k256
emit_htj2k htj2k32 "$OUT/grad_half_none.exr" grad_half_htj2k32

# Constant color. OpenEXR 3.5 divides every tile into one tile-part per
# resolution, and here all but the first hold only empty packets, which the
# reader must not mistake for data it cannot decode. The colors are repeated in
# TestHTJ2KConstantColorTilePartsRead.
CONST_DIR=$(mktemp -d)
oiiotool --pattern constant:color=0.5,0.25,0.125,1 64x40 4 -d half \
	--compression none -o "$CONST_DIR/constant.exr"
emit_htj2k htj2k32 "$CONST_DIR/constant.exr" constant_half_htj2k32

# UINT, which the reader refuses: OpenEXR stores it as plain integers, and
# go-jpeg2000 cannot hand those back. It is constant because OpenEXR 3.5 divides
# its tiles, and a constant chunk is the only divided kind that gets past the
# tile-part check to be refused for being UINT.
oiiotool --pattern constant:color=0.0001,0.00005,0 71x40 3 --chnames R,G,B \
	-d uint32 --compression none -o "$CONST_DIR/constant_uint.exr"
emit_htj2k htj2k32 "$CONST_DIR/constant_uint.exr" constant_uint_htj2k32

# PIZ with channels that hold fewer rows than the image has.
#
# A luminance/chroma image keeps its chroma channels at half resolution: a
# channel with ySampling 2 has a row only where y is a multiple of 2, and a
# scanline in the file holds that channel only on those rows. PIZ compresses a
# chunk a channel at a time, so on the way in and out the rows have to be
# regrouped, and this library regrouped them as if every channel had a row on
# every scanline. It read the reference's files wrongly and wrote files the
# reference read wrongly, with no error either way, and agreed with itself.
# Nothing here could have noticed: oiiotool will not open a file with
# subsampled channels, so the corpus had none.
#
# For the same reason oiiotool cannot make one, and no OpenEXR tool creates an
# image from nothing. scripts/subsampsrc.py writes the uncompressed source byte
# by byte from the file layout, with a pattern that says which channel, column
# and row every sample belongs to. The reference reads that file, which is the
# check that it is well formed, and exrmetrics rewrites it as PIZ. That rewrite
# is the fixture, so it is the reference's own PIZ like everything else here.
#
# Each argument after the name is one part: "xSampling ySampling" and then any
# options for subsampsrc.py. More than one part makes a multi-part file.
#
# Four things are required before a fixture is kept. The reference must rewrite
# the PIZ file and the source to the same uncompressed bytes, or the oracle is
# broken. Every chunk must be smaller than its samples (scripts/chunkpacked.py),
# or it was stored raw and PIZ never ran; the pattern is made of consecutive
# bit patterns so that even the 10-row last chunk compresses. Each part must be
# more than one chunk. And what the reference reads from the PIZ file, through
# scripts/exrpartdump, must be the pattern.
#
# A transcript of that reading would be 40 KB a file, so the golden is its
# SHA-256: of the "<channel> <x> <y> <value>" lines exrpartdump prints, in each
# channel's own coordinates, with the lines that describe the part kept beside
# it. The test rebuilds those lines from what it decodes.
#
# The windows: the format wants a data window's corner and size to be multiples
# of every channel's sampling, and the reference refuses a file where they are
# not. So with ySampling 2 a chunk always starts on a row the channel holds. A
# ySampling of 3 is what puts the second chunk's first row between two of the
# channel's rows.
emit_subsampled() {
	local name=$1
	shift
	local scratch n=0 xs ys opts srcs="" got
	scratch=$(mktemp -d)

	for part in "$@"; do
		read -r xs ys opts <<<"$part"
		[ $# -eq 1 ] || opts="$opts --name part$n"
		# shellcheck disable=SC2086
		python3 scripts/subsampsrc.py $opts "$scratch/src$n.exr" "$xs" "$ys" >"$scratch/pattern$n.dump"
		srcs="$srcs $scratch/src$n.exr"
		n=$((n + 1))
	done
	if [ $# -eq 1 ]; then
		cp "$scratch/src0.exr" "$scratch/src.exr"
	else
		# shellcheck disable=SC2086
		exrmultipart -combine -i $srcs -o "$scratch/src.exr" >/dev/null
	fi

	exrmetrics --convert -z piz "$scratch/src.exr" -o "$scratch/piz.exr" >/dev/null
	exrmetrics --convert -z none "$scratch/src.exr" -o "$scratch/src.plain.exr" >/dev/null
	exrmetrics --convert -z none "$scratch/piz.exr" -o "$scratch/piz.plain.exr" >/dev/null
	if ! cmp -s "$scratch/src.plain.exr" "$scratch/piz.plain.exr"; then
		echo "FATAL: the reference decodes $name.exr differently from the file it" \
			"was compressed from; the oracle is not usable." >&2
		exit 1
	fi
	if ! got=$(python3 scripts/chunkpacked.py --min-chunks 2 "$scratch/src.plain.exr" "$scratch/piz.exr"); then
		echo "FATAL: $name.exr: $got. A chunk stored raw never reaches PIZ." >&2
		exit 1
	fi

	: >"$scratch/golden"
	n=0
	for part in "$@"; do
		# -lines: libOpenEXR before 3.4.14 misplaces a subsampled channel's
		# rows when it reads a whole chunk that starts between two of them
		# (scripts/exrpartdump/exrpartdump.cpp). With the fix it is the same
		# reading either way.
		"$PARTDUMP" -part "$n" -lines "$scratch/piz.exr" >"$scratch/ref$n.dump"
		if ! got=$(python3 scripts/subsampcmp.py "$scratch/ref$n.dump" "$scratch/pattern$n.dump"); then
			echo "FATAL: part $n of $name.exr is not the pattern as the reference" \
				"reads it: $got" >&2
			exit 1
		fi
		{
			echo "part $n"
			grep '^#' "$scratch/ref$n.dump"
			echo "samples $(grep -vc '^#' "$scratch/ref$n.dump")"
			echo "sha256 $(grep -v '^#' "$scratch/ref$n.dump" |
				python3 -c 'import hashlib, sys; print(hashlib.sha256(sys.stdin.buffer.read()).hexdigest())')"
		} >>"$scratch/golden"
		n=$((n + 1))
	done

	cp "$scratch/piz.exr" "$OUT/$name.exr"
	cp "$scratch/golden" "$OUT/$name.sha256"
	echo "  $name ($*)"
}

echo "generating subsampled PIZ fixtures (channels with fewer rows than the image)"
PARTDUMP="$(mktemp -d)/exrpartdump"
# shellcheck disable=SC2046
c++ -std=c++17 -O1 -o "$PARTDUMP" scripts/exrpartdump/exrpartdump.cpp $(pkg-config --cflags --libs OpenEXR)
# 60x42 is two PIZ chunks, the second a partial one of ten rows.
emit_subsampled subsamp_2x2_piz "2 2 --origin 0,0"
emit_subsampled subsamp_1x2_piz "1 2 --origin 6,-12"
# No rows are missing at 2x1, so the defect never touched it: the control.
emit_subsampled subsamp_2x1_piz "2 1 --origin 6,-12"
emit_subsampled subsamp_2x3_piz "2 3 --origin -6,-9"
# UINT channels beside the HALF ones, one at full resolution and one subsampled.
emit_subsampled subsamp_mixed_2x2_piz "2 2 --origin 6,-12 --mixed"
emit_subsampled subsamp_multipart_piz "2 2 --origin 0,0" "2 3 --origin 6,-12 --mixed"

echo "done: $OUT"
du -sh "$OUT"
