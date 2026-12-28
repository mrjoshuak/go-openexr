/*
 * hufref.c -- run Huffman blocks through OpenEXR's own decoders and report
 * what each of them does.
 *
 * Input, one block per line, tab separated ('#' starts a comment):
 *
 *     name  nRaw  block-in-hex  [fast  slow]
 *
 * nRaw is the number of 16-bit values the caller expects, and the block is
 * what internal_huf_decompress is handed: the 20-byte header, the packed code
 * lengths, the coded bits. The optional last two fields are the verdicts on
 * record for the reference's two decoders, checked with -check:
 *
 *     na          not run (the fast decoder, for a block of 128 bits or fewer)
 *     err         any error
 *     ok:HHHH...  success, and the nRaw values it wrote, four hex digits each
 *
 * Output, one line per block, tab separated:
 *
 *     name  fast  slow  entry-fast-build  entry-slow-build  fast-note  slow-note
 *
 * "fast" and "slow" are the two branches of internal_huf_decompress called
 * directly; the two "entry" columns are internal_huf_decompress itself, built
 * with the fast decoder enabled (Apple clang, x86) and disabled (everything
 * else). An entry column that is not the branch that build would take is a
 * fault in this harness and is reported as one.
 *
 * Every decode runs twice, with the bytes after the block set to 0x00 and then
 * to 0xff. A verdict that changes with them was read from outside the block,
 * and is reported as "unstable".
 */

#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "hufref.h"

#define GUARD 256
#define STALE 0xbeef
#define CANARY 0xc0de

const char*
hufref_errname (int rv)
{
    switch (rv)
    {
        case 0: return "SUCCESS";
        case 1: return "OUT_OF_MEMORY";
        case 3: return "INVALID_ARGUMENT";
        case 4: return "ARGUMENT_OUT_OF_RANGE";
        case 23: return "CORRUPT_CHUNK";
    }
    return "?";
}

typedef struct
{
    int           ran;
    hufref_result res;
    char*         verdict; /* na | err | ok:HEX | unstable */
} outcome;

typedef int (*decoder) (
    const uint8_t*, uint64_t, uint16_t*, uint64_t, hufref_result*);

static int
entry_fast (
    const uint8_t* b, uint64_t n, uint16_t* o, uint64_t no, hufref_result* r)
{
    hufref_fast_entry (b, n, o, no, r);
    return 1;
}

static int
entry_slow (
    const uint8_t* b, uint64_t n, uint16_t* o, uint64_t no, hufref_result* r)
{
    hufref_slow_entry (b, n, o, no, r);
    return 1;
}

static int
branch_slow (
    const uint8_t* b, uint64_t n, uint16_t* o, uint64_t no, hufref_result* r)
{
    hufref_fast_slow (b, n, o, no, r);
    return 1;
}

/* One decode with the given byte after the block. Returns a malloc'd verdict. */
static char*
once (
    decoder        fn,
    const uint8_t* block,
    size_t         n,
    size_t         nOut,
    int            guard,
    hufref_result* res,
    int*           ran)
{
    uint8_t*  in  = (uint8_t*) malloc (n + GUARD);
    uint16_t* out = (uint16_t*) malloc ((nOut + GUARD) * sizeof (uint16_t));
    char*     verdict;

    memcpy (in, block, n);
    memset (in + n, guard, GUARD);
    for (size_t i = 0; i < nOut; i++)
        out[i] = STALE;
    for (size_t i = nOut; i < nOut + GUARD; i++)
        out[i] = CANARY;

    memset (res, 0, sizeof (*res));
    *ran = fn (in, n, out, nOut, res);

    for (size_t i = nOut; i < nOut + GUARD; i++)
        if (out[i] != CANARY)
        {
            fprintf (stderr, "a decoder wrote past the output buffer\n");
            exit (2);
        }

    if (!*ran)
        verdict = strdup ("na");
    else if (res->rv != 0)
        verdict = strdup ("err");
    else
    {
        verdict = (char*) malloc (4 + 4 * nOut);
        strcpy (verdict, "ok:");
        for (size_t i = 0; i < nOut; i++)
            snprintf (verdict + 3 + 4 * i, 5, "%04x", out[i]);
    }
    free (in);
    free (out);
    return verdict;
}

static outcome
run (decoder fn, const uint8_t* block, size_t n, size_t nOut)
{
    outcome       o;
    hufref_result again;
    int           ranAgain;
    char*         other;

    o.verdict = once (fn, block, n, nOut, 0x00, &o.res, &o.ran);
    other     = once (fn, block, n, nOut, 0xff, &again, &ranAgain);
    if (strcmp (o.verdict, other) != 0)
    {
        free (o.verdict);
        o.verdict = strdup ("unstable");
    }
    free (other);
    return o;
}

static int
hexval (int c)
{
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

static void
describe (char* dst, size_t size, const outcome* o)
{
    if (!o->ran)
        snprintf (dst, size, "not run: nBits <= 128");
    else
        snprintf (
            dst,
            size,
            "%s from %s%s%s",
            hufref_errname (o->res.rv),
            o->res.stage,
            o->res.note[0] ? "; " : "",
            o->res.note);
}

int
main (int argc, char** argv)
{
    int    check = 0, failures = 0, cases = 0;
    char*  line    = NULL;
    size_t lineCap = 0;

    for (int i = 1; i < argc; i++)
    {
        if (strcmp (argv[i], "-check") == 0)
            check = 1;
        else
        {
            fprintf (stderr, "usage: hufref [-check] < vectors.tsv\n");
            return 2;
        }
    }

    if (hufref_fast_enabled () != 1 || hufref_slow_enabled () != 0)
    {
        fprintf (
            stderr,
            "fasthuf_decode_enabled() is %d and %d in the two builds, want 1 "
            "and 0: the platform switch in refunit.c no longer matches the "
            "reference\n",
            hufref_fast_enabled (),
            hufref_slow_enabled ());
        return 2;
    }

    while (getline (&line, &lineCap, stdin) > 0)
    {
        char*    field[5] = {0};
        int      nField   = 0;
        size_t   nOut, n;
        uint8_t* block;
        outcome  fast, slow, entryFast, entrySlow;
        char     fastNote[400], slowNote[400];

        line[strcspn (line, "\r\n")] = 0;
        if (line[0] == 0 || line[0] == '#') continue;
        for (char* p = line; nField < 5; nField++)
        {
            field[nField] = p;
            p             = strchr (p, '\t');
            if (!p)
            {
                nField++;
                break;
            }
            *p++ = 0;
        }
        if (nField < 3)
        {
            fprintf (stderr, "malformed line: %s\n", line);
            return 2;
        }

        nOut  = (size_t) strtoull (field[1], NULL, 10);
        n     = strlen (field[2]) / 2;
        block = (uint8_t*) malloc (n + 1);
        for (size_t i = 0; i < n; i++)
        {
            int hi = hexval (field[2][2 * i]), lo = hexval (field[2][2 * i + 1]);
            if (hi < 0 || lo < 0)
            {
                fprintf (stderr, "%s: bad hex\n", field[0]);
                return 2;
            }
            block[i] = (uint8_t) (hi << 4 | lo);
        }

        fast      = run (hufref_fast_fast, block, n, nOut);
        slow      = run (branch_slow, block, n, nOut);
        entryFast = run (entry_fast, block, n, nOut);
        entrySlow = run (entry_slow, block, n, nOut);
        cases++;

        /* The entry point has to agree with the branch it would take. */
        if (strcmp (entrySlow.verdict, slow.verdict) != 0 ||
            entrySlow.res.rv != slow.res.rv ||
            strcmp (
                entryFast.verdict, fast.ran ? fast.verdict : slow.verdict) != 0 ||
            entryFast.res.rv != (fast.ran ? fast.res.rv : slow.res.rv))
        {
            fprintf (
                stderr,
                "%s: the entry point disagrees with its own branch "
                "(fast %s, slow %s, entry %s and %s)\n",
                field[0],
                fast.verdict,
                slow.verdict,
                entryFast.verdict,
                entrySlow.verdict);
            failures++;
        }

        if (check)
        {
            if (nField < 5)
            {
                fprintf (stderr, "%s: no verdicts on record\n", field[0]);
                failures++;
            }
            else
            {
                if (strcmp (field[3], fast.verdict) != 0)
                {
                    fprintf (
                        stderr,
                        "%s: fast decoder: on record %s, reference %s\n",
                        field[0],
                        field[3],
                        fast.verdict);
                    failures++;
                }
                if (strcmp (field[4], slow.verdict) != 0)
                {
                    fprintf (
                        stderr,
                        "%s: slow decoder: on record %s, reference %s\n",
                        field[0],
                        field[4],
                        slow.verdict);
                    failures++;
                }
            }
        }

        describe (fastNote, sizeof (fastNote), &fast);
        describe (slowNote, sizeof (slowNote), &slow);
        printf (
            "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
            field[0],
            fast.verdict,
            slow.verdict,
            entryFast.verdict,
            entrySlow.verdict,
            fastNote,
            slowNote);

        free (fast.verdict);
        free (slow.verdict);
        free (entryFast.verdict);
        free (entrySlow.verdict);
        free (block);
    }

    if (failures)
    {
        fprintf (stderr, "%d of %d blocks: FAIL\n", failures, cases);
        return 1;
    }
    fprintf (
        stderr,
        check ? "%d blocks: every verdict on record is the reference's\n"
              : "%d blocks\n",
        cases);
    return 0;
}
