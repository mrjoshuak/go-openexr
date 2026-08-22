#!/usr/bin/env bash
# clicmp.sh compares this repository's command-line tools against the
# libOpenEXR tools of the same name.
#
#   clicmp.sh <workdir>
#
# Prints one "ok"/"differ" line per comparison and exits non-zero if any
# comparison differed. It is a separate script rather than inline gate code
# because it needs a scratch tree and several fixtures per tool.
#
# The preview comparison is the reason this exists. A tool named
# exrmakepreview that produces a different preview from exrmakepreview is
# wrong in the way that matters least visibly: the file is valid, the
# attribute is the right size, every structural check passes, and the
# thumbnail simply does not look like the reference's. Ours diverged on 2304
# of 3072 bytes until the highlight knee was added — agreeing exactly at 0.18
# and drifting further the brighter the sample, which is precisely the range a
# constant-colour smoke test at mid grey would have called a pass.
set -u

WORK="${1:?usage: clicmp.sh <workdir>}"
mkdir -p "$WORK"
REPO="$(cd "$(dirname "$0")/.." && pwd)"
fails=0

need() { command -v "$1" >/dev/null 2>&1 || { echo "skip: $1 not installed"; exit 77; }; }
need oiiotool
need exrmakepreview
need exrstdattr
need exrheader

for t in exrstdattr exrmakepreview exrmanifest; do
	if ! (cd "$REPO" && go build -o "$WORK/$t" "./cmd/$t/"); then
		echo "differ: $t did not build"
		fails=$((fails + 1))
	fi
done
[ "$fails" -gt 0 ] && exit 1

# ---- exrmakepreview: the tone curve, sample by sample --------------------
# Constant fixtures across the range, because the divergence was zero at 0.18
# and grew with brightness. A single mid-grey fixture would have passed while
# every highlight in a real frame came out wrong.
prev_byte() {
	python3 - "$1" <<'PY'
import struct, sys
d = open(sys.argv[1], 'rb').read()
pos = 8
def rs():
    global pos
    s = pos
    while d[pos] != 0:
        pos += 1
    o = d[s:pos].decode(); pos += 1
    return o
while True:
    n = rs()
    if n == '':
        print("none"); break
    rs()
    sz = struct.unpack('<i', d[pos:pos+4])[0]; pos += 4
    if n == 'preview':
        print(d[pos+8]); break
    pos += sz
PY
}

for v in 0.0 0.05 0.1 0.18 0.25 0.5 1.0 2.0 8.0; do
	oiiotool --pattern "constant:color=$v,$v,$v" 16x16 3 -d half -o "$WORK/c.exr" >/dev/null 2>&1
	"$WORK/exrmakepreview" -w 8 "$WORK/c.exr" "$WORK/c_ours.exr" >/dev/null 2>&1
	exrmakepreview -w 8 "$WORK/c.exr" "$WORK/c_ref.exr" >/dev/null 2>&1
	a=$(prev_byte "$WORK/c_ours.exr")
	b=$(prev_byte "$WORK/c_ref.exr")
	if [ "$a" != "$b" ]; then
		echo "differ: exrmakepreview at linear $v gives $a, the reference gives $b"
		fails=$((fails + 1))
	fi
done
[ "$fails" -eq 0 ] && echo "ok: exrmakepreview matches the reference's tone curve at 9 levels from 0 to 8.0, knee included"

# ---- exrmakepreview: the spatial sampling ------------------------------
# The constant fixtures above cannot see this and did not: on a flat image
# every downsampling strategy agrees, so a check built only from them verified
# the tone curve while silently passing a tool that box-filtered where the
# reference point-samples. On noise the two differed on 476 of 660 bytes.
# The fixture here is noise for exactly that reason, and the comparison is
# byte-for-byte over the whole preview rather than one pixel.
oiiotool --pattern noise:type=uniform:seed=11 128x96 3 -d half -o "$WORK/n.exr" >/dev/null 2>&1
"$WORK/exrmakepreview" -w 15 "$WORK/n.exr" "$WORK/n_ours.exr" >/dev/null 2>&1
exrmakepreview -w 15 "$WORK/n.exr" "$WORK/n_ref.exr" >/dev/null 2>&1
if d=$(python3 "$REPO/scripts/prevcmp.py" "$WORK/n_ours.exr" "$WORK/n_ref.exr"); then
	echo "ok: exrmakepreview reproduces the reference's preview byte for byte on a noise image, so the sampling grid matches and not merely the tone curve"
else
	echo "differ: exrmakepreview on noise — $d"
	fails=$((fails + 1))
fi

# ---- exrstdattr: the attributes land where the reference puts them -------
oiiotool --pattern constant:color=0.5,0.4,0.3 32x32 3 -d half -o "$WORK/s.exr" >/dev/null 2>&1
"$WORK/exrstdattr" -owner "gate" -string k v "$WORK/s.exr" "$WORK/s_ours.exr" >/dev/null 2>&1
exrstdattr -owner "gate" -string k v "$WORK/s.exr" "$WORK/s_ref.exr" >/dev/null 2>&1
ours=$(exrheader "$WORK/s_ours.exr" 2>&1 | grep -E '^(owner|k) ' | sort)
ref=$(exrheader "$WORK/s_ref.exr" 2>&1 | grep -E '^(owner|k) ' | sort)
if [ "$ours" = "$ref" ] && [ -n "$ours" ]; then
	echo "ok: exrstdattr writes attributes the reference reads identically to its own"
else
	echo "differ: exrstdattr — ours [$ours] reference [$ref]"
	fails=$((fails + 1))
fi

# ---- exrmanifest: reports what is there, invents nothing -----------------
# This library has no idmanifest decoder, so the check is that the tool says so
# rather than that it decodes. A tool that printed a plausible manifest it had
# not decoded would be the worst outcome available here.
# The manifest is decoded now, so the check is that our reading of an
# undocumented format agrees with the reference tool's, field for field. Every
# value below is taken from exrmanifest's own output for this file.
out=$("$WORK/exrmanifest" "$REPO/exr/testdata/11.deep.exr" 2>&1)
man_ok=1
for want in \
	"hashScheme: MurmurHash3_32" \
	"encoding  : id" \
	"channels  : particleid" \
	"hashScheme: none" \
	"523461226" \
	"3739501011" \
	"circle/medium blue" \
	"circle/small yellow"; do
	echo "$out" | grep -qF "$want" || { man_ok=0; echo "differ: exrmanifest output lacks '$want'"; }
done
# The IDs are delta-encoded, so a wrong accumulator is right on the first row
# and wrong on every later one. Checking the last row is what catches that.
if [ "$man_ok" = "1" ]; then
	echo "ok: exrmanifest decodes the ID manifest to the same channels, hash schemes, encodings and ID-to-name rows that the reference tool prints, last delta-accumulated ID included"
else
	fails=$((fails + 1))
fi

# Single-file output is byte-identical to the reference's, including the
# not-found wording. Multi-file deliberately is not: the reference prints no
# filename at all, even for several files, so its own multi-file output cannot
# say which result belongs to which file. Ours prints a path header there. That
# is a divergence on purpose and the only one in these tools, so it is asserted
# rather than left to be discovered — if the reference ever starts
# disambiguating, this check is what notices.
oiiotool --pattern constant:color=0.1 8x8 1 -d half -o "$WORK/m1.exr" >/dev/null 2>&1
a=$("$WORK/exrmanifest" "$WORK/m1.exr" 2>&1)
b=$(exrmanifest "$WORK/m1.exr" 2>&1)
if [ "$a" = "$b" ]; then
	echo "ok: exrmanifest single-file output is byte-identical to the reference's"
else
	echo "differ: exrmanifest single-file — ours [$a] reference [$b]"
	fails=$((fails + 1))
fi
multi=$("$WORK/exrmanifest" "$WORK/m1.exr" "$WORK/m1.exr" 2>&1 | grep -c "m1.exr:")
if [ "$multi" = "2" ]; then
	echo "ok: exrmanifest attributes each result to its file when given several, which the reference does not do"
else
	echo "differ: exrmanifest multi-file printed $multi path headers, want 2"
	fails=$((fails + 1))
fi

exit $((fails > 0))
