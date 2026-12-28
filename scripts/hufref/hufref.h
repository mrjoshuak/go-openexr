/*
 * hufref.h -- what refunit.c exports to the harness.
 *
 * refunit.c is compiled twice, once with the reference's fast decoder switched
 * on and once with it switched off, so the two sets of names are told apart by
 * a prefix: hufref_fast_ and hufref_slow_.
 */

#ifndef HUFREF_H
#define HUFREF_H

#include <stddef.h>
#include <stdint.h>

/* One decode, as far as it got. rv is what the entry point would return. */
typedef struct
{
    int  rv;        /* the exr_result_t */
    char stage[24]; /* the call that produced rv */
    char note[200]; /* stage by stage, and the fast decoder's own message */
} hufref_result;

#define HUFREF_DECL(prefix)                                                    \
    /* 1 if this unit's internal_huf_decompress takes the fast decoder. */     \
    int prefix##enabled (void);                                                \
    /* internal_huf_decompress itself. */                                      \
    void prefix##entry (                                                       \
        const uint8_t* block,                                                  \
        uint64_t       n,                                                      \
        uint16_t*      out,                                                    \
        uint64_t       nOut,                                                   \
        hufref_result* res);                                                   \
    /* The entry point's fast branch, called whatever nBits is. Returns 0     \
     * and runs nothing when nBits <= 128: fasthuf_decode reads sixteen       \
     * bytes before it looks at anything. */                                   \
    int prefix##fast (                                                         \
        const uint8_t* block,                                                  \
        uint64_t       n,                                                      \
        uint16_t*      out,                                                    \
        uint64_t       nOut,                                                   \
        hufref_result* res);                                                   \
    /* The entry point's slow branch, called whatever nBits is. */             \
    void prefix##slow (                                                        \
        const uint8_t* block,                                                  \
        uint64_t       n,                                                      \
        uint16_t*      out,                                                    \
        uint64_t       nOut,                                                   \
        hufref_result* res);

HUFREF_DECL (hufref_fast_)
HUFREF_DECL (hufref_slow_)

const char* hufref_errname (int rv);

#endif /* HUFREF_H */
