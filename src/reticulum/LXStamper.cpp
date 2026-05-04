#include "LXStamper.h"

#include <esp_random.h>
#include <mbedtls/md.h>
#include <string.h>
#include <vector>

namespace LXStamper {

namespace {

// msgpack encoding of a small non-negative integer, matching umsgpack used in
// LXStamper.py. We only ever pass n in [0,999].
size_t msgpackUInt(uint16_t n, uint8_t out[3]) {
    if (n < 128) { out[0] = (uint8_t)n; return 1; }
    if (n < 256) { out[0] = 0xCC; out[1] = (uint8_t)n; return 2; }
    out[0] = 0xCD; out[1] = (uint8_t)(n >> 8); out[2] = (uint8_t)(n & 0xFF);
    return 3;
}

// HKDF-Expand(SHA256) per RFC 5869, with `info` empty.
// OKM = T(1) || T(2) || ... where T(i) = HMAC(PRK, T(i-1) || info || i)
// Returns false on error. okmLen ≤ 255 * 32 (8160 B).
bool hkdfExpandSha256Empty(const uint8_t* prk, size_t prkLen,
                           uint8_t* okm, size_t okmLen) {
    const mbedtls_md_info_t* md = mbedtls_md_info_from_type(MBEDTLS_MD_SHA256);
    if (!md) return false;
    const size_t hashLen = 32;
    size_t produced = 0;
    uint8_t T[32] = {};
    size_t Tlen = 0;
    uint8_t counter = 1;
    while (produced < okmLen) {
        // input = T(prev) || info(empty) || counter
        uint8_t buf[33];
        size_t bufLen = 0;
        if (Tlen > 0) { memcpy(buf, T, Tlen); bufLen = Tlen; }
        buf[bufLen++] = counter;
        if (mbedtls_md_hmac(md, prk, prkLen, buf, bufLen, T) != 0) return false;
        Tlen = hashLen;
        size_t take = (okmLen - produced) < hashLen ? (okmLen - produced) : hashLen;
        memcpy(okm + produced, T, take);
        produced += take;
        counter++;
    }
    return true;
}

// Full HKDF (Extract + Expand) with empty info.
bool hkdfSha256Empty(const uint8_t* salt, size_t saltLen,
                     const uint8_t* ikm,  size_t ikmLen,
                     uint8_t* okm, size_t okmLen) {
    const mbedtls_md_info_t* md = mbedtls_md_info_from_type(MBEDTLS_MD_SHA256);
    if (!md) return false;
    uint8_t prk[32];
    if (mbedtls_md_hmac(md, salt, saltLen, ikm, ikmLen, prk) != 0) return false;
    bool ok = hkdfExpandSha256Empty(prk, 32, okm, okmLen);
    return ok;
}

// SHA256(transient_id || msgpack(n)) -> 32-byte salt
bool computeSalt(const uint8_t transientId[32], uint16_t n, uint8_t outSalt[32]) {
    uint8_t mp[3];
    size_t mpLen = msgpackUInt(n, mp);

    mbedtls_sha256_context ctx;
    mbedtls_sha256_init(&ctx);
    if (mbedtls_sha256_starts_ret(&ctx, 0) != 0) { mbedtls_sha256_free(&ctx); return false; }
    if (mbedtls_sha256_update_ret(&ctx, transientId, 32) != 0) { mbedtls_sha256_free(&ctx); return false; }
    if (mbedtls_sha256_update_ret(&ctx, mp, mpLen) != 0) { mbedtls_sha256_free(&ctx); return false; }
    if (mbedtls_sha256_finish_ret(&ctx, outSalt) != 0) { mbedtls_sha256_free(&ctx); return false; }
    mbedtls_sha256_free(&ctx);
    return true;
}

}  // namespace

bool buildBaseContext(const uint8_t transientId[32], mbedtls_sha256_context* outBaseCtx) {
    if (!outBaseCtx) return false;

    mbedtls_sha256_init(outBaseCtx);
    if (mbedtls_sha256_starts_ret(outBaseCtx, 0) != 0) {
        mbedtls_sha256_free(outBaseCtx);
        return false;
    }

    // Stream 1000 × 256 bytes through the hash without ever holding the
    // full 256 KB buffer in memory.
    uint8_t block[WORKBLOCK_BLOCK_BYTES];
    uint8_t salt[32];
    for (int n = 0; n < WORKBLOCK_EXPAND_ROUNDS_PN; n++) {
        if (!computeSalt(transientId, (uint16_t)n, salt)) {
            mbedtls_sha256_free(outBaseCtx);
            return false;
        }
        if (!hkdfSha256Empty(salt, sizeof(salt),
                             transientId, 32,
                             block, WORKBLOCK_BLOCK_BYTES)) {
            mbedtls_sha256_free(outBaseCtx);
            return false;
        }
        if (mbedtls_sha256_update_ret(outBaseCtx, block, WORKBLOCK_BLOCK_BYTES) != 0) {
            mbedtls_sha256_free(outBaseCtx);
            return false;
        }
    }
    return true;
}

bool stampValid(const mbedtls_sha256_context* baseCtx, const uint8_t stamp[32], int cost) {
    if (cost <= 0 || cost > 256) return false;

    mbedtls_sha256_context attempt;
    mbedtls_sha256_init(&attempt);
    mbedtls_sha256_clone(&attempt, baseCtx);  // void in mbedtls 2.x
    if (mbedtls_sha256_update_ret(&attempt, stamp, 32) != 0) {
        mbedtls_sha256_free(&attempt);
        return false;
    }
    uint8_t hash[32];
    if (mbedtls_sha256_finish_ret(&attempt, hash) != 0) {
        mbedtls_sha256_free(&attempt);
        return false;
    }
    mbedtls_sha256_free(&attempt);

    // Test: BE_uint256(hash) <= (1 << (256-cost))
    // Equivalent: the first `cost` MSB bits of the hash are all zero.
    int fullZeroBytes = cost / 8;
    int partialBits   = cost % 8;
    for (int i = 0; i < fullZeroBytes; i++) {
        if (hash[i] != 0) return false;
    }
    if (partialBits > 0) {
        uint8_t mask = (uint8_t)(0xFFu << (8 - partialBits));
        if ((hash[fullZeroBytes] & mask) != 0) return false;
    }
    return true;
}

bool generate(const uint8_t transientId[32], int cost,
              uint8_t outStamp[STAMP_SIZE],
              std::function<bool()> shouldAbort,
              std::function<void(uint64_t)> progressCb) {
    if (cost <= 0) {
        memset(outStamp, 0, STAMP_SIZE);
        return true;
    }

    mbedtls_sha256_context base;
    if (!buildBaseContext(transientId, &base)) return false;

    uint8_t stamp[STAMP_SIZE];
    uint64_t attempts = 0;
    bool found = false;
    while (!found) {
        if (shouldAbort && (attempts & 0xFF) == 0 && shouldAbort()) break;
        if (progressCb && (attempts & 0x3FF) == 0 && attempts > 0) progressCb(attempts);
        esp_fill_random(stamp, STAMP_SIZE);
        attempts++;
        if (stampValid(&base, stamp, cost)) {
            memcpy(outStamp, stamp, STAMP_SIZE);
            found = true;
        }
    }
    mbedtls_sha256_free(&base);
    if (progressCb) progressCb(attempts);
    return found;
}

}  // namespace LXStamper
