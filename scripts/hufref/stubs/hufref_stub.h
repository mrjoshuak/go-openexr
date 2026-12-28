/*
 * hufref_stub.h -- the few declarations OpenEXR's internal_huf.c takes from
 * the rest of OpenEXRCore, so that the file compiles on its own.
 *
 * Nothing here is copied from OpenEXR beyond names the reference file refers
 * to. The error codes carry the values openexr_errors.h gives them, so a
 * number printed by the harness is the number the library would return.
 */

#ifndef HUFREF_STUB_H
#define HUFREF_STUB_H

#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>

typedef int32_t exr_result_t;

enum
{
    EXR_ERR_SUCCESS               = 0,
    EXR_ERR_OUT_OF_MEMORY         = 1,
    EXR_ERR_INVALID_ARGUMENT      = 3,
    EXR_ERR_ARGUMENT_OUT_OF_RANGE = 4,
    EXR_ERR_CORRUPT_CHUNK         = 23
};

struct _priv_exr_context_t;
typedef const struct _priv_exr_context_t* exr_const_context_t;

/* The reference reads three members of its context: the two allocator hooks
 * and print_error, which the fast decoder calls with the reason for a
 * refusal. The harness records that reason. */
struct _priv_exr_context_t
{
    exr_result_t (*print_error) (
        exr_const_context_t ctxt, exr_result_t code, const char* msg, ...);
    void* (*alloc_fn) (size_t);
    void (*free_fn) (void*);
};

typedef struct
{
    exr_const_context_t context;
} exr_decode_pipeline_t;

static inline void*
internal_exr_alloc (size_t bytes)
{
    return malloc (bytes);
}

static inline void
internal_exr_free (void* ptr)
{
    free (ptr);
}

#endif /* HUFREF_STUB_H */
