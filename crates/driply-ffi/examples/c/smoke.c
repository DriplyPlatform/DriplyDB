/*
 * A C program that uses DriplyDB through driply.h. It is both an example and a
 * check that the generated header is valid C and matches the built library.
 *
 * Build and run (from the repository root, after
 * `cargo build -p driply-ffi --profile ffi`):
 *
 *   Linux:   cc crates/driply-ffi/examples/c/smoke.c -Icrates/driply-ffi/include \
 *               -Ltarget/ffi -ldriply_ffi -o smoke && LD_LIBRARY_PATH=target/ffi ./smoke smoke.drip
 *   macOS:   same, with DYLD_LIBRARY_PATH instead of LD_LIBRARY_PATH
 *   Windows: cl crates\driply-ffi\examples\c\smoke.c /Icrates\driply-ffi\include ^
 *               target\ffi\driply_ffi.dll.lib /Fe:smoke.exe   (driply_ffi.dll must be on PATH)
 *
 * Exit status 0 means every step behaved as documented.
 */
#include <stdio.h>
#include <string.h>

#include "driply.h"

static driply_str str(const char *text) {
    driply_str s;
    s.ptr = (const uint8_t *)text;
    s.len = strlen(text);
    return s;
}

static const driply_str ABSENT = {NULL, 0};

#define CHECK(cond)                                                                  \
    do {                                                                             \
        if (!(cond)) {                                                               \
            fprintf(stderr, "smoke.c:%d: check failed: %s (last error: %s: %s)\n",   \
                    __LINE__, #cond, driply_error_name(driply_last_error_code()),    \
                    driply_last_error_message());                                    \
            return 1;                                                                \
        }                                                                            \
    } while (0)

int main(int argc, char **argv) {
    const char *path = argc > 1 ? argv[1] : "smoke.drip";
    driply_handle db = 0, txn = 0;
    driply_buf out = {NULL, 0};
    uint64_t version = 0;
    int32_t found = -1;

    CHECK(driply_abi_version() == DRIPLY_ABI_VERSION);
    printf("DriplyDB %s, C ABI %u\n", driply_version(), (unsigned)driply_abi_version());

    remove(path);
    CHECK(driply_open(str(path), ABSENT, DRIPLY_KEY_NONE, ABSENT, &db) == DRIPLY_OK);

    /* A record, then a compare-and-set that must fail. */
    CHECK(driply_put(db, str("people"), str("ada"), str("{\"name\":\"Ada\",\"age\":36}"), &version) == DRIPLY_OK);
    CHECK(version == 1);
    CHECK(driply_put_if(db, str("people"), str("ada"), 7, str("{}"), NULL) == DRIPLY_CONFLICT);
    CHECK(strcmp(driply_error_name(driply_last_error_code()), "conflict") == 0);
    CHECK(strlen(driply_last_error_message()) > 0);

    /* Two writes that are saved together. */
    CHECK(driply_txn_begin(db, 0, &txn) == DRIPLY_OK);
    CHECK(driply_put(txn, str("people"), str("bob"), str("{\"name\":\"Bob\",\"age\":25}"), NULL) == DRIPLY_OK);
    CHECK(driply_stream_append(txn, str("audit"), str("evt-1"), str("{\"added\":\"bob\"}"), NULL, NULL) == DRIPLY_OK);
    CHECK(driply_txn_commit(txn) == DRIPLY_OK);

    /* Read back; the buffer is ours until we free it. */
    CHECK(driply_get(db, str("people"), str("bob"), &out, &found) == DRIPLY_OK);
    CHECK(found == 1 && out.ptr != NULL && out.len == strlen((const char *)out.ptr));
    printf("bob = %s\n", (const char *)out.ptr);
    CHECK(strstr((const char *)out.ptr, "\"Bob\"") != NULL);
    driply_buf_free(&out);
    CHECK(out.ptr == NULL && out.len == 0);

    CHECK(driply_get(db, str("people"), str("nobody"), &out, &found) == DRIPLY_OK);
    CHECK(found == 0 && out.ptr == NULL);

    /* A query with a parameter. */
    CHECK(driply_query(db, str("from people | filter age > $min | count"), str("{\"min\":30}"), ABSENT, &out) == DRIPLY_OK);
    printf("older than 30: %s\n", (const char *)out.ptr);
    CHECK(strstr((const char *)out.ptr, "\"count\":1") != NULL);
    driply_buf_free(&out);

    /* Misuse comes back as an error, not a crash. */
    CHECK(driply_txn_commit(txn) == DRIPLY_INVALID_INPUT);            /* finished transaction */
    CHECK(driply_get(db, str("people"), str("bob"), NULL, &found) == DRIPLY_INVALID_INPUT); /* null output */
    CHECK(driply_close(db) == DRIPLY_OK);
    CHECK(driply_put(db, str("people"), str("x"), str("1"), NULL) == DRIPLY_INVALID_INPUT); /* closed handle */
    CHECK(driply_close(db) == DRIPLY_INVALID_INPUT);

    remove(path);
    printf("ok\n");
    return 0;
}
