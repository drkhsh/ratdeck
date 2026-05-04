#pragma once

#include <Arduino.h>
#include <Bytes.h>
#include <mbedtls/sha256.h>
#include <functional>

// LXMF propagation stamp PoW (LXStamper.py).
//
//   workblock = concat over n in [0..999]:
//       HKDF(length=256, ikm=transient_id, salt=SHA256(transient_id || msgpack(n)))
//   stamp_valid(stamp) iff
//       SHA256(workblock || stamp)  interpreted as big-endian uint256
//       <=  (1 << (256 - cost))
//   stamp = 32 bytes (random until valid)
//
// 256 KB workblock is fed through the hash as it's generated (no full-buffer
// allocation), and the SHA-256 midstate is cached so each PoW attempt is one
// extra block — decisive for ESP32 viability.
namespace LXStamper {

constexpr int   WORKBLOCK_EXPAND_ROUNDS_PN = 1000;
constexpr size_t WORKBLOCK_BLOCK_BYTES     = 256;
constexpr size_t STAMP_SIZE                = 32;

// Build a SHA-256 context that has consumed the entire workblock for the
// given 32-byte transient_id. On success, *outBaseCtx is initialised and
// holds the midstate; caller must mbedtls_sha256_free it. Returns false on
// HKDF/alloc errors.
bool buildBaseContext(const uint8_t transientId[32], mbedtls_sha256_context* outBaseCtx);

// Single test: does SHA256(workblock || stamp) satisfy the cost target?
// baseCtx is the precomputed midstate (cloned, not mutated).
bool stampValid(const mbedtls_sha256_context* baseCtx, const uint8_t stamp[32], int cost);

// Search for a valid stamp. Returns true and fills outStamp on success.
// shouldAbort() is polled periodically; if it returns true, search aborts.
// progressCb is called every ~1024 attempts with the running attempt count.
bool generate(const uint8_t transientId[32], int cost,
              uint8_t outStamp[STAMP_SIZE],
              std::function<bool()> shouldAbort = nullptr,
              std::function<void(uint64_t attempts)> progressCb = nullptr);

}  // namespace LXStamper
