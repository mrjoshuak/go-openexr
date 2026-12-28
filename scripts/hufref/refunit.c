/*
 * refunit.c -- OpenEXR's internal_huf.c, compiled as it is, with its static
 * functions made reachable.
 *
 * The reference file is included, not copied: HUFREF_SOURCE is its path, and
 * run.sh fetches it. This file is compiled twice.
 *
 *   -DHUFREF_FAST=1   fasthuf_decode_enabled() returns 1, as it does when the
 *                     library is built by Apple clang or for x86.
 *   -DHUFREF_FAST=0   it returns 0, as it does for every other target, arm64
 *                     Linux among them.
 *
 * That function is the only thing in the file that depends on the platform,
 * and it decides at compile time, from the macros tested below. So the same
 * two builds can be had on any host by setting those macros after the system
 * headers have been read.
 */

#include <inttypes.h>
#include <math.h>
#include <stdarg.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "hufref.h"
#include "hufref_stub.h"

#ifndef HUFREF_FAST
#    error "compile with -DHUFREF_FAST=0 or -DHUFREF_FAST=1"
#endif
#ifndef HUFREF_SOURCE
#    error "compile with -DHUFREF_SOURCE=\"/path/to/internal_huf.c\""
#endif

#if !defined(__GNUC__) && !defined(__clang__)
#    error "the platform switch below is written for gcc and clang"
#endif

#if HUFREF_FAST
#    define HUFREF_SYM(name) hufref_fast_##name
#    if !(defined(__APPLE__) && defined(__clang__)) && !defined(__i386__) &&  \
        !defined(__x86_64__) && !defined(__e2k__)
#        define __x86_64__ 1
#    endif
#else
#    define HUFREF_SYM(name) hufref_slow_##name
#    pragma GCC diagnostic ignored "-Wbuiltin-macro-redefined"
#    undef __APPLE__
#    undef __i386__
#    undef __x86_64__
#    undef __e2k__
#endif

/* The reference's four external functions would collide between the two
 * builds of this file. */
#define internal_exr_huf_compress_spare_bytes                                  \
    HUFREF_SYM (internal_exr_huf_compress_spare_bytes)
#define internal_exr_huf_decompress_spare_bytes                                \
    HUFREF_SYM (internal_exr_huf_decompress_spare_bytes)
#define internal_huf_compress HUFREF_SYM (internal_huf_compress)
#define internal_huf_decompress HUFREF_SYM (internal_huf_decompress)

uint64_t     internal_exr_huf_compress_spare_bytes (void);
uint64_t     internal_exr_huf_decompress_spare_bytes (void);
exr_result_t internal_huf_compress (
    uint64_t*, void*, uint64_t, const uint16_t*, uint64_t, void*, uint64_t);
exr_result_t internal_huf_decompress (
    exr_decode_pipeline_t*,
    const uint8_t*,
    uint64_t,
    uint16_t*,
    uint64_t,
    void*,
    uint64_t);

#include HUFREF_SOURCE

/* The fast decoder says why it refused through the context's print_error. */
static char captured[160];

static exr_result_t
capture (exr_const_context_t ctxt, exr_result_t code, const char* msg, ...)
{
    va_list ap;
    (void) ctxt;
    va_start (ap, msg);
    vsnprintf (captured, sizeof (captured), msg, ap);
    va_end (ap);
    return code;
}

static const struct _priv_exr_context_t context = {capture, malloc, free};

static void
finish (hufref_result* res, int rv, const char* stage, const char* note)
{
    res->rv = rv;
    snprintf (res->stage, sizeof (res->stage), "%s", stage);
    snprintf (
        res->note,
        sizeof (res->note),
        "%s%s%s",
        note,
        note[0] && captured[0] ? "; " : "",
        captured);
}

int
HUFREF_SYM (enabled) (void)
{
    return fasthuf_decode_enabled ();
}

void
HUFREF_SYM (entry) (
    const uint8_t* block,
    uint64_t       n,
    uint16_t*      out,
    uint64_t       nOut,
    hufref_result* res)
{
    exr_decode_pipeline_t decode;
    uint64_t              sparebytes = internal_exr_huf_decompress_spare_bytes ();
    void*                 spare      = calloc (1, sparebytes);
    int                   rv;

    decode.context = &context;
    captured[0]    = 0;
    rv = internal_huf_decompress (&decode, block, n, out, nOut, spare, sparebytes);
    finish (res, rv, "internal_huf_decompress", "");
    free (spare);
}

/*
 * The two functions below are internal_huf_decompress with its branch taken
 * out of the caller's hands: the lines before the branch, then one side of it,
 * statement for statement, recording what each call returned. Where the entry
 * point ignores a return value, so do they.
 */

static int
before_branch (
    const uint8_t*  block,
    uint64_t        n,
    uint64_t        nOut,
    uint32_t*       im,
    uint32_t*       iM,
    uint32_t*       nBits,
    uint64_t*       nBytes,
    hufref_result*  res)
{
    captured[0] = 0;
    if (n < 20)
    {
        finish (
            res,
            nOut != 0 ? EXR_ERR_INVALID_ARGUMENT : EXR_ERR_SUCCESS,
            "header",
            "fewer than 20 bytes");
        return 0;
    }
    *im    = readUInt (block);
    *iM    = readUInt (block + 4);
    *nBits = readUInt (block + 12);
    if (*im >= HUF_ENCSIZE || *iM >= HUF_ENCSIZE)
    {
        finish (res, EXR_ERR_CORRUPT_CHUNK, "header", "im or iM out of range");
        return 0;
    }
    *nBytes = (((uint64_t) (*nBits) + 7)) / 8;
    if (20 + *nBytes > n)
    {
        finish (
            res, EXR_ERR_OUT_OF_MEMORY, "header", "20 + nBytes > nCompressed");
        return 0;
    }
    return 1;
}

int
HUFREF_SYM (fast) (
    const uint8_t* block,
    uint64_t       n,
    uint16_t*      out,
    uint64_t       nOut,
    hufref_result* res)
{
    uint32_t        im, iM, nBits;
    uint64_t        nBytes;
    const uint8_t*  ptr = block + 20;
    FastHufDecoder* fhd;
    exr_result_t    rv;

    /* A block of 128 bits or fewer is never the fast decoder's, whatever else
     * is wrong with it. */
    if (n >= 20 && readUInt (block + 12) <= 128) return 0;
    if (!before_branch (block, n, nOut, &im, &iM, &nBits, &nBytes, res))
        return 1;

    fhd = (FastHufDecoder*) calloc (1, sizeof (FastHufDecoder));
    rv  = fasthuf_initialize (&context, fhd, &ptr, n - 20, im, iM, (int) iM);
    if (rv != EXR_ERR_SUCCESS)
        finish (res, rv, "fasthuf_initialize", "");
    else if ((uint64_t) (ptr - block) + nBytes > n)
        finish (
            res, EXR_ERR_OUT_OF_MEMORY, "after table", "table + nBytes > nCompressed");
    else
    {
        rv = fasthuf_decode (&context, fhd, ptr, nBits, out, nOut);
        finish (res, rv, "fasthuf_decode", "");
    }
    free (fhd);
    return 1;
}

void
HUFREF_SYM (slow) (
    const uint8_t* block,
    uint64_t       n,
    uint16_t*      out,
    uint64_t       nOut,
    hufref_result* res)
{
    uint32_t       im, iM, nBits;
    uint64_t       nBytes, nLeft;
    const uint8_t* ptr = block + 20;
    uint64_t*      freq;
    HufDec*        hdec;
    exr_result_t   unpack, rv;
    char           note[120];

    if (!before_branch (block, n, nOut, &im, &iM, &nBits, &nBytes, res)) return;

    freq = (uint64_t*) calloc (
        1, HUF_ENCSIZE * sizeof (uint64_t) + HUF_DECSIZE * sizeof (HufDec));
    hdec  = (HufDec*) (freq + HUF_ENCSIZE);
    nLeft = n - 20;

    hufClearDecTable (hdec);
    unpack = hufUnpackEncTable (&ptr, &nLeft, im, iM, freq);
    snprintf (
        note,
        sizeof (note),
        "hufUnpackEncTable=%s%s",
        hufref_errname (unpack),
        unpack != EXR_ERR_SUCCESS ? " (ignored by the entry point)" : "");

    if (nBits > 8 * nLeft)
        finish (res, EXR_ERR_CORRUPT_CHUNK, "nBits > 8 * nLeft", note);
    else
    {
        rv = hufBuildDecTable (&context, freq, im, iM, hdec);
        if (rv != EXR_ERR_SUCCESS)
            finish (res, rv, "hufBuildDecTable", note);
        else
        {
            rv = hufDecode (freq, hdec, ptr, nBits, iM, nOut, out);
            finish (res, rv, "hufDecode", note);
        }
        hufFreeDecTable (&context, hdec);
    }
    free (freq);
}
