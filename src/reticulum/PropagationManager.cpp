#include "PropagationManager.h"

#include "ReticulumManager.h"
#include "LXMFManager.h"
#include "LXStamper.h"
#include "storage/FlashStore.h"

#include <ArduinoJson.h>
#include <MsgPack.h>
#include <mbedtls/sha256.h>
#include <algorithm>

PropagationManager* PropagationManager::_activeInstance = nullptr;

namespace {
constexpr unsigned long RESOLVE_TIMEOUT_MS  = 30000;
constexpr unsigned long LINK_TIMEOUT_MS     = 30000;
constexpr unsigned long REQUEST_TIMEOUT_MS  = 60000;
constexpr unsigned long COOLDOWN_MS         = 60000;
constexpr uint8_t MAX_RESOLVE_REQUESTS      = 6;     // ~6 * 5s spaced via _stepStartedMs delta
constexpr unsigned long RESOLVE_RETRY_MS    = 5000;
}

namespace {

std::string bytesToHex(const RNS::Bytes& b) {
    static const char* H = "0123456789abcdef";
    std::string out;
    out.reserve(b.size() * 2);
    for (size_t i = 0; i < b.size(); i++) {
        uint8_t v = b.data()[i];
        out.push_back(H[v >> 4]);
        out.push_back(H[v & 0x0F]);
    }
    return out;
}

bool hexToBytes(const std::string& hex, RNS::Bytes& out) {
    if (hex.size() % 2 != 0) return false;
    std::vector<uint8_t> tmp;
    tmp.reserve(hex.size() / 2);
    auto nib = [](char c, uint8_t& o) {
        if (c >= '0' && c <= '9') { o = c - '0'; return true; }
        if (c >= 'a' && c <= 'f') { o = 10 + c - 'a'; return true; }
        if (c >= 'A' && c <= 'F') { o = 10 + c - 'A'; return true; }
        return false;
    };
    for (size_t i = 0; i < hex.size(); i += 2) {
        uint8_t hi = 0, lo = 0;
        if (!nib(hex[i], hi) || !nib(hex[i + 1], lo)) return false;
        tmp.push_back((hi << 4) | lo);
    }
    out = RNS::Bytes(tmp.data(), tmp.size());
    return true;
}

bool sameHash(const RNS::Bytes& a, const RNS::Bytes& b) {
    if (a.size() != b.size()) return false;
    return memcmp(a.data(), b.data(), a.size()) == 0;
}

}  // namespace

void PropagationManager::received_announce(const RNS::Bytes& destination_hash,
                                            const RNS::Identity& announced_identity,
                                            const RNS::Bytes& app_data) {
    std::string idHex = announced_identity ? announced_identity.hexhash() : std::string();
    noteAnnounce(destination_hash, idHex, app_data.data(), app_data.size());
    Serial.printf("[PROP-ANN] %s (id=%s) app_data=%dB\n",
                  destination_hash.toHex().c_str(),
                  idHex.substr(0, 8).c_str(),
                  (int)app_data.size());
}

bool PropagationManager::begin(ReticulumManager* rns, LXMFManager* lxmf, FlashStore* flash) {
    _rns = rns;
    _lxmf = lxmf;
    _flash = flash;
    if (!_flash) {
        Serial.println("[PROP] no flash store — running unpersisted");
        return false;
    }
    load();
    loadOutQueue();
    Serial.printf("[PROP] begin: %d configured node(s), auto=%d interval=%us, %d queued out\n",
                  (int)_nodes.size(), _autoSyncEnabled ? 1 : 0, _syncIntervalSec,
                  (int)_outQueue.size());
    return true;
}

void PropagationManager::loop() {
    if (_step != SyncStep::Idle && _step != SyncStep::Cooldown) advance();
    if (!_autoSyncEnabled && !_syncRequested) return;
    tickAutoSync();
}

void PropagationManager::tickAutoSync() {
    unsigned long now = millis();
    if (_step != SyncStep::Idle) return;
    if (now < _cooldownUntilMs) return;
    bool dueByInterval = _autoSyncEnabled &&
        (_lastAutoSyncMs == 0 || (now - _lastAutoSyncMs) >= (unsigned long)_syncIntervalSec * 1000UL);
    bool dueByRequest = _syncRequested;
    bool dueByOutbound = !_outQueue.empty();
    if (!dueByInterval && !dueByRequest && !dueByOutbound) return;

    _syncRequested = false;
    _lastAutoSyncMs = now;

    for (auto& n : _nodes) {
        if (!n.enabled) continue;
        if (!n.accepting) {
            Serial.printf("[PROP] node %s is not accepting; skipping\n",
                          bytesToHex(n.destHash).substr(0, 8).c_str());
            continue;
        }
        startSyncFor(n);
        return;  // one node at a time
    }
}

void PropagationManager::startSyncFor(PropagationNode& node) {
    _activeNodeHash = node.destHash;
    _activeInstance = this;
    _stepStartedMs = millis();
    _resolveAttempts = 0;
    _state = PropSyncState::Connecting;
    _wantsList.clear();
    _havesList.clear();

    // Need both Identity (for Destination construction) and a Path (so RNS can
    // route Link establishment packets). Both populate via Transport::request_path.
    if (!RNS::Identity::recall(node.destHash) || !RNS::Transport::has_path(node.destHash)) {
        RNS::Transport::request_path(node.destHash);
        _resolveAttempts = 1;
        _step = SyncStep::Resolving;
        Serial.printf("[PROP] resolving %s\n", bytesToHex(node.destHash).substr(0, 8).c_str());
        return;
    }
    _step = SyncStep::Resolving;
    advance();
}

void PropagationManager::advance() {
    PropagationNode* node = activeNode();
    if (!node) { _step = SyncStep::Idle; _state = PropSyncState::Idle; return; }
    unsigned long now = millis();

    switch (_step) {
        case SyncStep::Resolving: {
            RNS::Identity id = RNS::Identity::recall(node->destHash);
            bool path = RNS::Transport::has_path(node->destHash);
            if (id && path) {
                _activeDest = RNS::Destination(id, RNS::Type::Destination::OUT,
                                               RNS::Type::Destination::SINGLE,
                                               "lxmf", "propagation");
                _activeLink = RNS::Link(_activeDest, onLinkEstablishedCb, onLinkClosedCb);
                _step = SyncStep::Linking;
                _stepStartedMs = now;
                _state = PropSyncState::Connecting;
                Serial.printf("[PROP] linking to %s\n",
                              bytesToHex(node->destHash).substr(0, 8).c_str());
                return;
            }
            if ((now - _stepStartedMs) >= RESOLVE_TIMEOUT_MS) {
                abortSync("resolve timeout");
                return;
            }
            // Periodic re-request while we wait
            if (_resolveAttempts < MAX_RESOLVE_REQUESTS &&
                (now - _stepStartedMs) >= (unsigned long)_resolveAttempts * RESOLVE_RETRY_MS) {
                RNS::Transport::request_path(node->destHash);
                _resolveAttempts++;
            }
            return;
        }
        case SyncStep::Linking: {
            if (_activeLink && _activeLink.status() == RNS::Type::Link::ACTIVE) {
                handleLinkEstablished();
                return;
            }
            if ((now - _stepStartedMs) >= LINK_TIMEOUT_MS) {
                abortSync("link timeout");
            }
            return;
        }
        case SyncStep::Listing:
        case SyncStep::Fetching: {
            if ((now - _stepStartedMs) >= REQUEST_TIMEOUT_MS) {
                abortSync("request timeout");
            }
            return;
        }
        case SyncStep::Purging: {
            // Already ingested — purge timeout is non-fatal; just complete.
            if ((now - _stepStartedMs) >= REQUEST_TIMEOUT_MS) {
                Serial.println("[PROP] purge timed out (ingested already, continuing)");
                completeSync();
            }
            return;
        }
        case SyncStep::Sending: {
            // PoW worker driving an outbound message — don't touch the queue
            // while the worker is still running.
            PowState ps = _powState.load();
            if (ps == PowState::Running) {
                // Sanity: bail if the worker has been spinning for too long
                // (e.g. stamp_cost too high for this hardware).
                if ((now - _powStartedMs) > 10UL * 60UL * 1000UL) {
                    Serial.println("[PROP] PoW exceeded 10 min — aborting");
                    cancelPow();
                    if (!_outQueue.empty()) { _outQueue.pop_front(); persistOutQueue(); }
                    _stepStartedMs = now;
                }
                return;
            }
            if (ps == PowState::Done) {
                finalizeStampedSend();
                return;
            }
            if (ps == PowState::Aborted || ps == PowState::Failed) {
                Serial.printf("[PROP] PoW ended without stamp (state=%d) — dropping\n", (int)ps);
                _powState.store(PowState::Idle);
                _stampingLxmData.clear();
                if (!_outQueue.empty()) { _outQueue.pop_front(); persistOutQueue(); }
                _stepStartedMs = now;
                return;
            }

            if (_resourceInFlight) {
                // Resources can take seconds; bail if the link dies or the
                // transfer stalls beyond the request timeout.
                if (!_activeLink || _activeLink.status() != RNS::Type::Link::ACTIVE) {
                    Serial.println("[PROP] link died during Resource transfer");
                    _outboundResource.cancel();
                    _outboundResource = {RNS::Type::NONE};
                    _resourceInFlight = false;
                    abortSync("link died mid-resource");
                }
                if ((now - _resourceStartedMs) >= 5UL * REQUEST_TIMEOUT_MS) {
                    Serial.println("[PROP] Resource transfer timed out");
                    _outboundResource.cancel();
                    _outboundResource = {RNS::Type::NONE};
                    _resourceInFlight = false;
                    if (!_outQueue.empty()) {
                        _outQueue.pop_front();
                        persistOutQueue();
                    }
                    _stepStartedMs = now;
                }
                return;
            }
            // Packet path is fire-and-forget — space them out so we don't
            // hammer the link buffer.
            if ((now - _stepStartedMs) >= 500) {
                if (_outQueue.empty()) { completeSync(); return; }
                if (!_activeLink || _activeLink.status() != RNS::Type::Link::ACTIVE) {
                    abortSync("link died mid-send");
                    return;
                }
                _stepStartedMs = now;
                sendOneOutbound();
            }
            return;
        }
        default: return;
    }
}

void PropagationManager::handleLinkEstablished() {
    PropagationNode* node = activeNode();
    if (!node || !_activeLink || !_rns) { abortSync("no active state"); return; }
    Serial.printf("[PROP] link ACTIVE to %s — identifying\n",
                  bytesToHex(node->destHash).substr(0, 8).c_str());
    _activeLink.identify(_rns->identity());
    issueListRequest();
}

void PropagationManager::handleLinkClosed() {
    if (_step == SyncStep::Idle || _step == SyncStep::Cooldown) return;
    abortSync("link closed");
}

void PropagationManager::issueListRequest() {
    // [None, None] — tells server to reply with the full transient_id list
    // for the identified peer (LXMRouter.py:1445-1449).
    MsgPack::Packer packer;
    packer.to_array(nullptr, nullptr);
    RNS::Bytes data(packer.data(), packer.size());

    _step = SyncStep::Listing;
    _state = PropSyncState::Syncing;
    _stepStartedMs = millis();

    auto rr = _activeLink.request(RNS::Bytes("/get"), data,
                                  onListResponseCb, onListFailedCb, nullptr,
                                  REQUEST_TIMEOUT_MS / 1000.0);
    if (!rr) {
        abortSync("list request rejected");
    }
}

void PropagationManager::handleListResponse(const RNS::Bytes& payload) {
    Serial.printf("[PROP] list response: %d bytes\n", (int)payload.size());

    // Parse: msgpack array of 32-byte transient_id bins.
    _wantsList.clear();
    _havesList.clear();
    const uint8_t* p = payload.data();
    size_t len = payload.size();
    if (len == 0) { Serial.println("[PROP] empty list — done"); completeSync(); return; }

    size_t off = 0;
    uint8_t a = p[off++];
    size_t arrLen = 0;
    if ((a & 0xF0) == 0x90) arrLen = a & 0x0F;
    else if (a == 0xDC) { if (off + 2 > len) { abortSync("list parse"); return; }
        arrLen = ((size_t)p[off] << 8) | p[off+1]; off += 2; }
    else if (a == 0xDD) { if (off + 4 > len) { abortSync("list parse"); return; }
        arrLen = ((size_t)p[off] << 24) | ((size_t)p[off+1] << 16) |
                 ((size_t)p[off+2] << 8) | p[off+3]; off += 4; }
    else { abortSync("list not array"); return; }

    for (size_t i = 0; i < arrLen && off < len; i++) {
        uint8_t bt = p[off++];
        size_t blen = 0;
        if (bt == 0xC4) { if (off >= len) break; blen = p[off++]; }
        else if (bt == 0xC5) { if (off + 2 > len) break; blen = ((size_t)p[off] << 8) | p[off+1]; off += 2; }
        else if (bt == 0xC6) { if (off + 4 > len) break;
            blen = ((size_t)p[off] << 24) | ((size_t)p[off+1] << 16) |
                   ((size_t)p[off+2] << 8) | p[off+3]; off += 4; }
        else { Serial.printf("[PROP] list element type unexpected: 0x%02X\n", bt); break; }
        if (off + blen > len || blen == 0) break;
        // transient_ids are SHA256-truncated — always 32 bytes per spec. Drop anything else.
        if (blen != 32) {
            Serial.printf("[PROP] list element wrong size %u (expected 32) — dropping\n",
                          (unsigned)blen);
            off += blen;
            continue;
        }
        RNS::Bytes tid(p + off, blen);
        off += blen;
        if (isDeliveredId(tid)) _havesList.push_back(tid);
        else _wantsList.push_back(tid);
    }

    Serial.printf("[PROP] list: %d total, %d wants, %d already have\n",
                  (int)arrLen, (int)_wantsList.size(), (int)_havesList.size());

    if (_wantsList.empty()) {
        completeSync();
        return;
    }
    issueFetchRequest();
}

void PropagationManager::handleListFailed() {
    abortSync("list request failed");
}

void PropagationManager::issueFetchRequest() {
    // [wants, [], transfer_kb] — haves sent in separate purge request after ingest.
    PropagationNode* node = activeNode();
    if (!node) { abortSync("active node lost"); return; }
    uint32_t kb = node->transferLimitKb > 0 ? node->transferLimitKb : 32;
    MsgPack::Packer packer;
    packer.pack(MsgPack::arr_size_t(3));
    packer.pack(MsgPack::arr_size_t(_wantsList.size()));
    for (const auto& tid : _wantsList) packer.packBinary(tid.data(), tid.size());
    packer.pack(MsgPack::arr_size_t(0)); // empty haves
    packer.pack(kb);
    RNS::Bytes data(packer.data(), packer.size());

    _step = SyncStep::Fetching;
    _stepStartedMs = millis();
    Serial.printf("[PROP] fetching %d msgs (limit %u kB)\n", (int)_wantsList.size(), kb);

    auto rr = _activeLink.request(RNS::Bytes("/get"), data,
                                  onFetchResponseCb, onFetchFailedCb, nullptr,
                                  REQUEST_TIMEOUT_MS / 1000.0);
    if (!rr) {
        abortSync("fetch request rejected");
    }
}

void PropagationManager::handleFetchResponse(const RNS::Bytes& payload) {
    Serial.printf("[PROP] fetch response: %d bytes\n", (int)payload.size());

    if (!_rns || !_lxmf) { completeSync(); return; }

    // Parse: msgpack array of [dest_hash:16][pn_encrypted_payload] bins.
    const uint8_t* p = payload.data();
    size_t len = payload.size();
    if (len == 0) { completeSync(); return; }

    size_t off = 0;
    uint8_t a = p[off++];
    size_t arrLen = 0;
    if ((a & 0xF0) == 0x90) arrLen = a & 0x0F;
    else if (a == 0xDC) { if (off + 2 > len) { abortSync("fetch parse"); return; }
        arrLen = ((size_t)p[off] << 8) | p[off+1]; off += 2; }
    else if (a == 0xDD) { if (off + 4 > len) { abortSync("fetch parse"); return; }
        arrLen = ((size_t)p[off] << 24) | ((size_t)p[off+1] << 16) |
                 ((size_t)p[off+2] << 8) | p[off+3]; off += 4; }
    else { abortSync("fetch not array"); return; }

    const RNS::Bytes ourDest = _rns->destination().hash();
    std::vector<RNS::Bytes> ingestedIds;
    int ingested = 0, dropped = 0;

    for (size_t i = 0; i < arrLen && off < len; i++) {
        uint8_t bt = p[off++];
        size_t blen = 0;
        if (bt == 0xC4) { if (off >= len) break; blen = p[off++]; }
        else if (bt == 0xC5) { if (off + 2 > len) break; blen = ((size_t)p[off] << 8) | p[off+1]; off += 2; }
        else if (bt == 0xC6) { if (off + 4 > len) break;
            blen = ((size_t)p[off] << 24) | ((size_t)p[off+1] << 16) |
                   ((size_t)p[off+2] << 8) | p[off+3]; off += 4; }
        else { break; }
        if (off + blen > len || blen < 17) { off += blen; continue; }

        const uint8_t* blob = p + off;
        size_t blobLen = blen;
        off += blen;

        // transient_id = full_hash([dest:16][pn_encrypted]) — used by the node's
        // index, matches what the listing step returned. Compute before split.
        RNS::Bytes blobBytes(blob, blobLen);
        RNS::Bytes transientId = RNS::Identity::full_hash(blobBytes);

        RNS::Bytes destHash(blob, 16);
        if (destHash != ourDest) {
            Serial.printf("[PROP] blob[%d] destHash mismatch — dropping\n", (int)i);
            dropped++;
            continue;
        }

        RNS::Bytes encrypted(blob + 16, blobLen - 16);
        RNS::Bytes plaintext{RNS::Type::NONE};
        try {
            plaintext = _rns->destination().decrypt(encrypted);
        } catch (...) {
            Serial.printf("[PROP] blob[%d] decrypt threw — dropping\n", (int)i);
            dropped++;
            continue;
        }
        // Spec floor (LXMRouter.py:2316): plaintext must be >= 96
        // ([src:16] + [sig:64] + minimum 16 bytes msgpack content).
        if (plaintext.size() < 96) {
            Serial.printf("[PROP] blob[%d] decrypt too short (%d bytes) — dropping\n",
                          (int)i, (int)plaintext.size());
            dropped++;
            continue;
        }

        // Reassemble full LXM frame: [dest:16][src:16][sig:64][msgpack]
        std::vector<uint8_t> full;
        full.reserve(16 + plaintext.size());
        full.insert(full.end(), blob, blob + 16);
        full.insert(full.end(), plaintext.data(), plaintext.data() + plaintext.size());

        Serial.printf("[PROP] blob[%d] %u bytes -> %u plaintext, ingesting\n",
                      (int)i, (unsigned)blobLen, (unsigned)plaintext.size());
        _lxmf->ingestLxmFrame(full.data(), full.size(), destHash);

        recordDeliveredId(transientId);
        ingestedIds.push_back(transientId);
        ingested++;
    }
    if (auto* node = activeNode()) node->messagesReceived += ingested;
    Serial.printf("[PROP] fetch done: ingested=%d dropped=%d\n", ingested, dropped);

    if (!ingestedIds.empty()) {
        issuePurgeRequest(ingestedIds);
    } else {
        completeSync();
    }
}

void PropagationManager::issuePurgeRequest(const std::vector<RNS::Bytes>& transientIds) {
    // [None, [tids...]] — tells server to drop messages we just ingested
    // (LXMRouter.py:1577-1583). Fire-and-forget; we move to Idle on response or fail.
    MsgPack::Packer packer;
    packer.pack(MsgPack::arr_size_t(2));
    packer.pack(nullptr);
    packer.pack(MsgPack::arr_size_t(transientIds.size()));
    for (const auto& tid : transientIds) packer.packBinary(tid.data(), tid.size());
    RNS::Bytes data(packer.data(), packer.size());

    _step = SyncStep::Purging;
    _stepStartedMs = millis();
    Serial.printf("[PROP] purging %d msgs from node\n", (int)transientIds.size());

    auto rr = _activeLink.request(RNS::Bytes("/get"), data,
                                  [](const RNS::RequestReceipt&) {
                                      if (_activeInstance) _activeInstance->completeSync();
                                  },
                                  [](const RNS::RequestReceipt&) {
                                      // Purge failure isn't fatal — we already ingested.
                                      // Server may re-send next sync; recordDeliveredId
                                      // will filter them on the next list step.
                                      if (_activeInstance) _activeInstance->completeSync();
                                  },
                                  nullptr,
                                  REQUEST_TIMEOUT_MS / 1000.0);
    if (!rr) completeSync();
}

void PropagationManager::handleFetchFailed() {
    abortSync("fetch request failed");
}

void PropagationManager::completeSync() {
    PropagationNode* node = activeNode();

    // After inbound is done (purge or direct from list), if anything is queued
    // outbound and the link is still alive, drain it before tearing down.
    if (node && _activeLink && _activeLink.status() == RNS::Type::Link::ACTIVE
        && !_outQueue.empty()) {
        _step = SyncStep::Sending;
        _stepStartedMs = millis();
        Serial.printf("[PROP] sending %d queued msg(s)\n", (int)_outQueue.size());
        sendOneOutbound();
        return;
    }

    if (node) {
        node->lastSyncMs = millis();
        _lastSyncSuccessMs = millis();
        Serial.printf("[PROP] sync complete for %s\n",
                      bytesToHex(node->destHash).substr(0, 8).c_str());
        persist();
    }
    if (_resourceInFlight) {
        _outboundResource.cancel();
        _outboundResource = {RNS::Type::NONE};
        _resourceInFlight = false;
    }
    cancelPow();
    if (_activeLink) _activeLink.teardown();
    _activeLink = {RNS::Type::NONE};
    _activeDest = {RNS::Type::NONE};
    _activeNodeHash = RNS::Bytes();
    _activeInstance = nullptr;
    _step = SyncStep::Idle;
    _state = PropSyncState::Idle;
}

void PropagationManager::abortSync(const char* why) {
    if (PropagationNode* node = activeNode()) {
        node->syncFailures++;
        Serial.printf("[PROP] sync aborted (%s) for %s\n", why ? why : "?",
                      bytesToHex(node->destHash).substr(0, 8).c_str());
    } else {
        Serial.printf("[PROP] sync aborted (%s) — node lost\n", why ? why : "?");
    }
    if (_resourceInFlight) {
        _outboundResource.cancel();
        _outboundResource = {RNS::Type::NONE};
        _resourceInFlight = false;
    }
    cancelPow();
    if (_activeLink) _activeLink.teardown();
    _activeLink = {RNS::Type::NONE};
    _activeDest = {RNS::Type::NONE};
    _activeNodeHash = RNS::Bytes();
    _activeInstance = nullptr;
    _step = SyncStep::Cooldown;
    _state = PropSyncState::Cooldown;
    _cooldownUntilMs = millis() + COOLDOWN_MS;
    persist();
}

void PropagationManager::onLinkEstablishedCb(RNS::Link& link) {
    (void)link;
    if (_activeInstance) _activeInstance->handleLinkEstablished();
}

void PropagationManager::onLinkClosedCb(RNS::Link& link) {
    (void)link;
    if (_activeInstance) _activeInstance->handleLinkClosed();
}

void PropagationManager::onListResponseCb(const RNS::RequestReceipt& r) {
    if (!_activeInstance) return;
    _activeInstance->handleListResponse(r.get_response());
}

void PropagationManager::onListFailedCb(const RNS::RequestReceipt& r) {
    (void)r;
    if (_activeInstance) _activeInstance->handleListFailed();
}

void PropagationManager::onFetchResponseCb(const RNS::RequestReceipt& r) {
    if (!_activeInstance) return;
    _activeInstance->handleFetchResponse(r.get_response());
}

void PropagationManager::onFetchFailedCb(const RNS::RequestReceipt& r) {
    (void)r;
    if (_activeInstance) _activeInstance->handleFetchFailed();
}

bool PropagationManager::addNode(const RNS::Bytes& destHash, const std::string& identityHex,
                                 const std::string& name) {
    if (destHash.size() == 0) return false;
    if (_nodes.size() >= kMaxNodes) {
        Serial.println("[PROP] node cap reached");
        return false;
    }
    if (findNode(destHash)) return false;
    PropagationNode n;
    n.destHash = destHash;
    n.identityHex = identityHex;
    n.name = name;
    n.enabled = false;
    _nodes.push_back(n);
    persist();
    return true;
}

bool PropagationManager::removeNode(const RNS::Bytes& destHash) {
    auto it = std::find_if(_nodes.begin(), _nodes.end(),
                           [&](const PropagationNode& n) { return sameHash(n.destHash, destHash); });
    if (it == _nodes.end()) return false;
    _nodes.erase(it);
    persist();
    return true;
}

bool PropagationManager::enableNode(const RNS::Bytes& destHash, bool enabled) {
    auto* n = findNode(destHash);
    if (!n) return false;
    if (n->enabled == enabled) return true;
    n->enabled = enabled;
    persist();
    return true;
}

void PropagationManager::noteAnnounce(const RNS::Bytes& destHash, const std::string& identityHex,
                                      const uint8_t* appData, size_t appDataLen) {
    PropagationNode decoded;
    decoded.destHash = destHash;
    decoded.identityHex = identityHex;
    decoded.lastSeenMs = millis();
    if (appData && appDataLen > 0) {
        decodeAnnounceAppData(appData, appDataLen, decoded);
    }

    if (auto* known = findNode(destHash)) {
        known->lastSeenMs = decoded.lastSeenMs;
        known->accepting = decoded.accepting;
        known->transferLimitKb = decoded.transferLimitKb;
        known->syncLimitKb = decoded.syncLimitKb;
        known->stampCost = decoded.stampCost;
        known->timebase = decoded.timebase;
        if (!decoded.name.empty()) known->name = decoded.name;
        return;
    }

    if (auto* c = findCandidate(destHash)) {
        *c = decoded; // refresh with latest decoded values
        return;
    }
    if (_candidates.size() >= kMaxCandidates) {
        auto oldest = std::min_element(_candidates.begin(), _candidates.end(),
            [](const PropagationNode& a, const PropagationNode& b) { return a.lastSeenMs < b.lastSeenMs; });
        if (oldest != _candidates.end()) _candidates.erase(oldest);
    }
    _candidates.push_back(decoded);
}

bool PropagationManager::decodeAnnounceAppData(const uint8_t* data, size_t len, PropagationNode& out) {
    // 7-element msgpack list per LXMRouter.py:307-319. Walked minimally
    // (no msgpack lib in this build); out retains partial results on error.
    if (len < 1) return false;
    uint8_t b0 = data[0];
    size_t arrLen = 0;
    size_t off = 0;
    if ((b0 & 0xF0) == 0x90) { arrLen = b0 & 0x0F; off = 1; }
    else if (b0 == 0xDC) {
        if (len < 3) return false;
        arrLen = ((size_t)data[1] << 8) | data[2];
        off = 3;
    } else if (b0 == 0xDD) {
        if (len < 5) return false;
        arrLen = ((size_t)data[1] << 24) | ((size_t)data[2] << 16) |
                 ((size_t)data[3] << 8)  | data[4];
        off = 5;
    } else {
        return false;
    }
    if (arrLen < 3) return false;

    // Skip element 0 (legacy bool), grab 1 (timebase int), 2 (state bool),
    // 3 (transfer kB), 4 (sync kB), 5 ([stamp_cost,...]), 6 (metadata dict).
    size_t idx = 0;
    while (idx < arrLen && off < len) {
        uint8_t t = data[off];
        auto skipString = [&](size_t headerLen, size_t strLen) -> bool {
            if (off + headerLen + strLen > len) return false;
            off += headerLen + strLen;
            return true;
        };
        auto readUint = [&](uint64_t& v, size_t& consumed) -> bool {
            if (off >= len) return false;
            uint8_t x = data[off];
            if (x <= 0x7F) { v = x; consumed = 1; return true; }
            if (x == 0xCC) { if (off + 2 > len) return false; v = data[off+1]; consumed = 2; return true; }
            if (x == 0xCD) { if (off + 3 > len) return false; v = ((uint64_t)data[off+1]<<8)|data[off+2]; consumed = 3; return true; }
            if (x == 0xCE) { if (off + 5 > len) return false;
                v = ((uint64_t)data[off+1]<<24)|((uint64_t)data[off+2]<<16)|
                    ((uint64_t)data[off+3]<<8)|data[off+4]; consumed = 5; return true; }
            if (x == 0xCF) { if (off + 9 > len) return false;
                v = 0; for (int i=0;i<8;i++) v = (v<<8)|data[off+1+i]; consumed = 9; return true; }
            return false;
        };

        if (idx == 1) { // timebase (int)
            uint64_t v = 0; size_t consumed = 0;
            if (readUint(v, consumed)) { out.timebase = (int64_t)v; off += consumed; }
            else off += 1; // skip unknown
        } else if (idx == 2) { // accepting (bool)
            out.accepting = (t == 0xC3);
            off += 1;
        } else if (idx == 3 || idx == 4) { // transfer/sync limit (int kB)
            uint64_t v = 0; size_t consumed = 0;
            if (readUint(v, consumed)) {
                if (idx == 3) out.transferLimitKb = (uint32_t)v;
                else out.syncLimitKb = (uint32_t)v;
                off += consumed;
            } else off += 1;
        } else if (idx == 5) { // [stamp_cost, flexibility, peering_cost]
            if ((t & 0xF0) == 0x90 && (t & 0x0F) >= 1) {
                size_t inner = t & 0x0F;
                off += 1;
                uint64_t v = 0; size_t consumed = 0;
                if (readUint(v, consumed)) {
                    out.stampCost = (uint32_t)v;
                    off += consumed;
                    inner -= 1;
                }
                // Skip remaining inner elements (flexibility, peering_cost) so
                // we can continue to idx 6 (the metadata dict with "name").
                while (inner > 0 && off < len) {
                    uint8_t skipT = data[off];
                    if (skipT <= 0x7F || (skipT & 0xE0) == 0xE0) { off += 1; }
                    else if (skipT == 0xCC) { off += 2; }
                    else if (skipT == 0xCD) { off += 3; }
                    else if (skipT == 0xCE) { off += 5; }
                    else if (skipT == 0xCF) { off += 9; }
                    else if (skipT == 0xC0 || skipT == 0xC2 || skipT == 0xC3) { off += 1; }
                    else { off = len; break; }  // unknown — bail out cleanly
                    inner--;
                }
            } else if (t == 0xC0) { // nil → no stamps required
                out.stampCost = 0;
                off += 1;
            } else {
                break;
            }
        } else if (idx == 6) { // metadata dict — extract "name" if present
            // Minimal: fixmap up to 15 entries (0x80..0x8F)
            if ((t & 0xF0) == 0x80) {
                size_t mapLen = t & 0x0F;
                off += 1;
                for (size_t m = 0; m < mapLen && off < len; m++) {
                    uint8_t kt = data[off];
                    std::string key;
                    if ((kt & 0xE0) == 0xA0) {
                        size_t kl = kt & 0x1F;
                        if (off + 1 + kl > len) break;
                        key.assign((const char*)data + off + 1, kl);
                        off += 1 + kl;
                    } else if (kt == 0xC4) {
                        if (off + 2 > len) break;
                        size_t kl = data[off+1];
                        if (off + 2 + kl > len) break;
                        key.assign((const char*)data + off + 2, kl);
                        off += 2 + kl;
                    } else {
                        break;
                    }
                    if (off >= len) break;
                    uint8_t vt = data[off];
                    std::string sval;
                    size_t vlen = 0, vhdr = 0;
                    if ((vt & 0xE0) == 0xA0) { vhdr = 1; vlen = vt & 0x1F; }
                    else if (vt == 0xD9) { if (off + 2 > len) break; vhdr = 2; vlen = data[off+1]; }
                    else if (vt == 0xC4) { if (off + 2 > len) break; vhdr = 2; vlen = data[off+1]; }
                    else { break; }
                    if (off + vhdr + vlen > len) break;
                    sval.assign((const char*)data + off + vhdr, vlen);
                    off += vhdr + vlen;
                    if (key == "name" && out.name.empty()) out.name = sval;
                }
                break;
            }
            break;
        } else {
            // idx 0 — skip whatever it is (typically bool 0xC2/0xC3)
            off += 1;
        }
        idx++;
    }
    return true;
}

bool PropagationManager::promoteCandidate(const RNS::Bytes& destHash) {
    auto it = std::find_if(_candidates.begin(), _candidates.end(),
                           [&](const PropagationNode& n) { return sameHash(n.destHash, destHash); });
    if (it == _candidates.end()) return false;
    bool ok = addNode(it->destHash, it->identityHex, it->name);
    _candidates.erase(it);
    return ok;
}

void PropagationManager::requestSyncNow() {
    _syncRequested = true;
}

void PropagationManager::setAutoSyncEnabled(bool e) {
    if (_autoSyncEnabled == e) return;
    _autoSyncEnabled = e;
    persist();
}

void PropagationManager::setSyncIntervalSec(uint32_t s) {
    if (s < 60) s = 60;
    if (_syncIntervalSec == s) return;
    _syncIntervalSec = s;
    persist();
}

PropagationNode* PropagationManager::findNode(const RNS::Bytes& destHash) {
    for (auto& n : _nodes) if (sameHash(n.destHash, destHash)) return &n;
    return nullptr;
}

PropagationNode* PropagationManager::findCandidate(const RNS::Bytes& destHash) {
    for (auto& c : _candidates) if (sameHash(c.destHash, destHash)) return &c;
    return nullptr;
}

bool PropagationManager::persist() {
    if (!_flash) return false;
    JsonDocument doc;
    doc["auto"] = _autoSyncEnabled;
    doc["fallback"] = _autoPropagateOnFail;
    doc["interval"] = _syncIntervalSec;
    auto arr = doc["nodes"].to<JsonArray>();
    for (const auto& n : _nodes) {
        auto j = arr.add<JsonObject>();
        j["h"] = bytesToHex(n.destHash);
        j["i"] = n.identityHex;
        j["n"] = n.name;
        j["e"] = n.enabled;
        j["sc"] = n.stampCost;
        j["tl"] = n.transferLimitKb;
        j["sl"] = n.syncLimitKb;
        j["r"] = n.messagesReceived;
    }
    String json;
    serializeJson(doc, json);
    if (!_flash->writeString(kConfigPath, json)) {
        Serial.println("[PROP] persist failed");
        return false;
    }
    return true;
}

bool PropagationManager::load() {
    if (!_flash || !_flash->exists(kConfigPath)) return false;
    String json = _flash->readString(kConfigPath);
    if (json.length() == 0) return false;
    JsonDocument doc;
    if (deserializeJson(doc, json)) {
        Serial.println("[PROP] config parse failed");
        return false;
    }
    _autoSyncEnabled = doc["auto"] | false;
    _autoPropagateOnFail = doc["fallback"] | false;
    _syncIntervalSec = doc["interval"] | 600;
    _nodes.clear();
    for (JsonObject j : doc["nodes"].as<JsonArray>()) {
        PropagationNode n;
        std::string hex = j["h"] | "";
        if (!hexToBytes(hex, n.destHash)) continue;
        n.identityHex = j["i"] | "";
        n.name = j["n"] | "";
        n.enabled = j["e"] | false;
        n.stampCost = j["sc"] | 0;
        n.transferLimitKb = j["tl"] | 0;
        n.syncLimitKb = j["sl"] | 0;
        n.messagesReceived = j["r"] | 0;
        _nodes.push_back(n);
        if (_nodes.size() >= kMaxNodes) break;
    }
    loadDelivered();
    return true;
}

void PropagationManager::recordDeliveredId(const RNS::Bytes& transientId) {
    std::string key = bytesToHex(transientId);
    if (_delivered.count(key)) return;
    if (_delivered.size() >= kMaxDelivered) {
        // Drop oldest
        auto oldest = _delivered.begin();
        for (auto it = _delivered.begin(); it != _delivered.end(); ++it) {
            if (it->second < oldest->second) oldest = it;
        }
        _delivered.erase(oldest);
    }
    _delivered[key] = millis();
    persistDelivered();
}

bool PropagationManager::isDeliveredId(const RNS::Bytes& transientId) const {
    return _delivered.count(bytesToHex(transientId)) > 0;
}

void PropagationManager::evictDelivered(unsigned long maxAgeMs) {
    unsigned long now = millis();
    for (auto it = _delivered.begin(); it != _delivered.end();) {
        if (now - it->second > maxAgeMs) it = _delivered.erase(it);
        else ++it;
    }
}

bool PropagationManager::persistDelivered() {
    if (!_flash) return false;
    evictDelivered();
    JsonDocument doc;
    auto arr = doc.to<JsonArray>();
    for (const auto& kv : _delivered) {
        auto j = arr.add<JsonObject>();
        j["h"] = kv.first;
        j["t"] = kv.second;
    }
    String json;
    serializeJson(doc, json);
    return _flash->writeString(kDeliveredPath, json);
}

bool PropagationManager::loadDelivered() {
    if (!_flash || !_flash->exists(kDeliveredPath)) return false;
    String json = _flash->readString(kDeliveredPath);
    if (json.length() == 0) return false;
    JsonDocument doc;
    if (deserializeJson(doc, json)) return false;
    _delivered.clear();
    for (JsonObject j : doc.as<JsonArray>()) {
        std::string h = j["h"] | "";
        unsigned long t = j["t"] | 0UL;
        if (!h.empty()) _delivered[h] = t;
    }
    return true;
}

void PropagationManager::setAutoPropagateOnFail(bool e) {
    if (_autoPropagateOnFail == e) return;
    _autoPropagateOnFail = e;
    persist();
}

bool PropagationManager::queueOutbound(const LXMFMessage& msg) {
    if (_outQueue.size() >= kMaxOutQueue) {
        Serial.println("[PROP] outbound queue full, refusing");
        return false;
    }
    if (msg.destHash.size() != 16 || msg.sourceHash.size() != 16) {
        Serial.println("[PROP] outbound: malformed dest/src hash, refusing");
        return false;
    }
    // Upfront validation — if we'd certainly drop in sendOneOutbound, refuse
    // here so LXMFManager keeps the message FAILED instead of misreporting SENT.
    if (!RNS::Identity::recall(msg.destHash)) {
        Serial.printf("[PROP] outbound: no identity for %s, refusing\n",
                      msg.destHash.toHex().substr(0, 8).c_str());
        return false;
    }
    // Check for an enabled node — propagation is useless without one.
    PropagationNode* enabled = nullptr;
    for (auto& n : _nodes) if (n.enabled) { enabled = &n; break; }
    if (!enabled) {
        Serial.println("[PROP] outbound: no enabled node, refusing");
        return false;
    }
    if (enabled->stampCost > 32) {
        // Anything beyond ~30-bit cost is impractical on this hardware even
        // with hardware SHA — refuse rather than burn cycles for hours.
        Serial.printf("[PROP] outbound: stamp_cost=%u too high for ESP32 worker, refusing\n",
                      enabled->stampCost);
        return false;
    }
    _outQueue.push_back(msg);
    persistOutQueue();
    Serial.printf("[PROP] queued outbound for %s (qsize=%d)\n",
                  msg.destHash.toHex().substr(0, 8).c_str(), (int)_outQueue.size());
    return true;
}

bool PropagationManager::sendOneOutbound() {
    if (!_rns || _outQueue.empty()) { completeSync(); return false; }
    if (!_activeLink || _activeLink.status() != RNS::Type::Link::ACTIVE) return false;

    // Take a copy so we can pop on success without affecting the in-flight send.
    LXMFMessage msg = _outQueue.front();

    // Recipient identity must be known to encrypt for them.
    RNS::Identity rid = RNS::Identity::recall(msg.destHash);
    if (!rid) {
        Serial.printf("[PROP] outbound %s: no identity, dropping\n",
                      msg.destHash.toHex().substr(0, 8).c_str());
        _outQueue.pop_front();
        persistOutQueue();
        return false;
    }

    // packFull yields [src:16][sig:64][packed_content] — exactly what becomes
    // the pn_encrypted plaintext (LXMessage.py:427).
    std::vector<uint8_t> innerVec = msg.packFull(_rns->identity());
    if (innerVec.empty()) {
        Serial.println("[PROP] outbound: packFull failed");
        _outQueue.pop_front();
        persistOutQueue();
        return false;
    }
    RNS::Bytes inner(innerVec.data(), innerVec.size());

    RNS::Destination outDest(rid, RNS::Type::Destination::OUT,
                             RNS::Type::Destination::SINGLE,
                             "lxmf", "delivery");
    RNS::Bytes encrypted = outDest.encrypt(inner);
    if (encrypted.size() == 0) {
        Serial.println("[PROP] outbound: encrypt failed");
        _outQueue.pop_front();
        persistOutQueue();
        return false;
    }

    // lxmf_data = [dest:16] || encrypted_inner
    std::vector<uint8_t> lxmfData;
    lxmfData.reserve(16 + encrypted.size());
    lxmfData.insert(lxmfData.end(), msg.destHash.data(), msg.destHash.data() + 16);
    lxmfData.insert(lxmfData.end(), encrypted.data(), encrypted.data() + encrypted.size());

    PropagationNode* node = activeNode();
    if (node && node->stampCost > 0) {
        // Kick PoW worker; send deferred to finalizeStampedSend().
        uint8_t tid[32];
        mbedtls_sha256_context ctx;
        mbedtls_sha256_init(&ctx);
        mbedtls_sha256_starts_ret(&ctx, 0);
        mbedtls_sha256_update_ret(&ctx, lxmfData.data(), lxmfData.size());
        mbedtls_sha256_finish_ret(&ctx, tid);
        mbedtls_sha256_free(&ctx);

        _stampingLxmData = std::move(lxmfData);
        uint32_t cost = node->stampCost;
        Serial.printf("[PROP] starting PoW for stamp_cost=%u (~%u attempts expected)\n",
                      (unsigned)cost,
                      (unsigned)(1u << (cost > 30 ? 30 : cost)));
        startPow(tid, (int)cost);
        return true;  // stay in Sending; finalizeStampedSend completes the cycle
    }

    // LXMRouter.py:1494 always strips the last 32 bytes as the stamp;
    // for cost=0, zero-fill satisfies the 1<<256 difficulty bound.
    std::vector<uint8_t> stamped = lxmfData;
    stamped.resize(stamped.size() + LXStamper::STAMP_SIZE, 0);

    // propagation_packed = msgpack [time, [lxmf_data || stamp]]  (LXMessage.py:433)
    MsgPack::Packer packer;
    packer.pack(MsgPack::arr_size_t(2));
    packer.pack((double)(msg.timestamp > 0 ? msg.timestamp : (millis() / 1000.0)));
    packer.pack(MsgPack::arr_size_t(1));
    packer.packBinary(stamped.data(), stamped.size());
    RNS::Bytes propagationPacked(packer.data(), packer.size());

    if (propagationPacked.size() <= RNS::Type::Reticulum::MDU) {
        Serial.printf("[PROP] sending propagated msg to %s (%u bytes, Packet)\n",
                      msg.destHash.toHex().substr(0, 8).c_str(),
                      (unsigned)propagationPacked.size());
        RNS::Packet pkt(_activeLink, propagationPacked);
        pkt.send();
        _outQueue.pop_front();
        persistOutQueue();
        return true;
    }

    // Oversize → Resource; _outboundResource keeps it alive until the
    // concluded callback, which also pops the queue.
    Serial.printf("[PROP] sending propagated msg to %s (%u bytes, Resource)\n",
                  msg.destHash.toHex().substr(0, 8).c_str(),
                  (unsigned)propagationPacked.size());
    _resourceInFlight = true;
    _resourceStartedMs = millis();
    _outboundResource = RNS::Resource(
        propagationPacked, _activeLink,
        /*advertise=*/true, /*auto_compress=*/false,
        onOutboundResourceConcludedCb,
        /*progress_callback=*/nullptr,
        /*timeout=*/0.0);
    if (!_outboundResource) {
        Serial.println("[PROP] Resource construction failed; dropping");
        _resourceInFlight = false;
        _outQueue.pop_front();
        persistOutQueue();
        return false;
    }
    // Don't pop yet — pop happens in onOutboundResourceConcludedCb after
    // checking COMPLETE vs FAILED.
    return true;
}

void PropagationManager::onOutboundResourceConcludedCb(const RNS::Resource& resource) {
    if (!_activeInstance) return;
    auto status = resource.status();
    bool complete = (status == RNS::Type::Resource::COMPLETE);
    Serial.printf("[PROP] outbound Resource concluded: status=%d (%s)\n",
                  (int)status, complete ? "COMPLETE" : "FAILED");
    if (!_activeInstance->_outQueue.empty()) {
        _activeInstance->_outQueue.pop_front();
        _activeInstance->persistOutQueue();
    }
    _activeInstance->_outboundResource = {RNS::Type::NONE};
    _activeInstance->_resourceInFlight = false;
    // advance() will pick up the next item on its next tick (Sending step)
    _activeInstance->_stepStartedMs = 0;
}

bool PropagationManager::persistOutQueue() {
    if (!_flash) return false;
    JsonDocument doc;
    auto arr = doc.to<JsonArray>();
    for (const auto& m : _outQueue) {
        auto j = arr.add<JsonObject>();
        j["d"] = m.destHash.toHex();
        j["s"] = m.sourceHash.toHex();
        j["c"] = m.content;
        j["t"] = m.title;
        j["ts"] = m.timestamp;
    }
    String json;
    serializeJson(doc, json);
    return _flash->writeString(kOutQueuePath, json);
}

void PropagationManager::powTaskEntry(void* arg) {
    auto* self = static_cast<PropagationManager*>(arg);
    self->_powAttempts.store(0);

    uint8_t stamp[LXStamper::STAMP_SIZE];
    bool ok = LXStamper::generate(
        self->_powTransientId, self->_powCost, stamp,
        [self]() { return self->_powAbortFlag.load(); },
        [self](uint64_t att) {
            self->_powAttempts.store(att);
            // Yield to avoid starving the IDLE task watchdog on this core.
            taskYIELD();
        });

    if (self->_powAbortFlag.load()) {
        self->_powState.store(PowState::Aborted);
    } else if (ok) {
        memcpy(self->_powResultStamp, stamp, LXStamper::STAMP_SIZE);
        self->_powState.store(PowState::Done);
    } else {
        self->_powState.store(PowState::Failed);
    }
    self->_powTask = nullptr;
    vTaskDelete(NULL);
}

void PropagationManager::startPow(const uint8_t transientId[32], int cost) {
    cancelPow();
    memcpy(_powTransientId, transientId, 32);
    _powCost = cost;
    _powAttempts.store(0);
    _powAbortFlag.store(false);
    _powStartedMs = millis();
    _powState.store(PowState::Running);
    // Pin to core 0 — Arduino loop, LVGL, and Reticulum all run on core 1.
    BaseType_t rc = xTaskCreatePinnedToCore(
        powTaskEntry, "lxmstamp",
        /*stack=*/8192, this, /*priority=*/1, &_powTask, /*core=*/0);
    if (rc != pdPASS) {
        Serial.println("[PROP] xTaskCreate for PoW failed");
        _powTask = nullptr;
        _powState.store(PowState::Failed);
    }
}

void PropagationManager::cancelPow() {
    if (_powState.load() == PowState::Running) {
        Serial.println("[PROP] cancelling PoW worker");
        _powAbortFlag.store(true);
        // The worker will check the flag and exit; give it a few ticks.
        for (int i = 0; i < 50 && _powState.load() == PowState::Running; i++) {
            vTaskDelay(pdMS_TO_TICKS(20));
        }
        // Worker didn't honor the abort in time — force-delete so a stale
        // Done/Failed store can't surface against a torn-down send context.
        if (_powState.load() == PowState::Running && _powTask) {
            Serial.println("[PROP] PoW worker unresponsive — force-deleting task");
            vTaskDelete(_powTask);
        }
    }
    _powState.store(PowState::Idle);
    _powAbortFlag.store(false);
    _powTask = nullptr;
    _stampingLxmData.clear();
}

void PropagationManager::finalizeStampedSend() {
    if (_outQueue.empty() || _stampingLxmData.empty() || !_activeLink ||
        _activeLink.status() != RNS::Type::Link::ACTIVE) {
        Serial.println("[PROP] finalizeStampedSend: state lost; skipping");
        _powState.store(PowState::Idle);
        _stampingLxmData.clear();
        if (!_outQueue.empty()) { _outQueue.pop_front(); persistOutQueue(); }
        _stepStartedMs = 0;
        return;
    }

    Serial.printf("[PROP] PoW done: %llu attempts in %lu ms\n",
                  (unsigned long long)_powAttempts.load(),
                  (unsigned long)(millis() - _powStartedMs));

    LXMFMessage msg = _outQueue.front();

    // lxm_data with stamp appended (LXStamper.py:53-65 expects this layout)
    std::vector<uint8_t> stamped = _stampingLxmData;
    stamped.insert(stamped.end(), _powResultStamp, _powResultStamp + LXStamper::STAMP_SIZE);

    MsgPack::Packer packer;
    packer.pack(MsgPack::arr_size_t(2));
    packer.pack((double)(msg.timestamp > 0 ? msg.timestamp : (millis() / 1000.0)));
    packer.pack(MsgPack::arr_size_t(1));
    packer.packBinary(stamped.data(), stamped.size());
    RNS::Bytes propagationPacked(packer.data(), packer.size());

    Serial.printf("[PROP] sending stamped propagated msg (%u bytes packed)\n",
                  (unsigned)propagationPacked.size());

    if (propagationPacked.size() <= RNS::Type::Reticulum::MDU) {
        RNS::Packet pkt(_activeLink, propagationPacked);
        pkt.send();
        _outQueue.pop_front();
        persistOutQueue();
    } else {
        _resourceInFlight = true;
        _resourceStartedMs = millis();
        _outboundResource = RNS::Resource(
            propagationPacked, _activeLink,
            true, false,
            onOutboundResourceConcludedCb, nullptr, 0.0);
        if (!_outboundResource) {
            Serial.println("[PROP] stamped Resource construction failed; dropping");
            _resourceInFlight = false;
            _outQueue.pop_front();
            persistOutQueue();
        }
    }

    _stampingLxmData.clear();
    _powState.store(PowState::Idle);
    _stepStartedMs = 0;
}

bool PropagationManager::loadOutQueue() {
    if (!_flash || !_flash->exists(kOutQueuePath)) return false;
    String json = _flash->readString(kOutQueuePath);
    if (json.length() == 0) return false;
    JsonDocument doc;
    if (deserializeJson(doc, json)) return false;
    _outQueue.clear();
    for (JsonObject j : doc.as<JsonArray>()) {
        LXMFMessage m;
        std::string dh = j["d"] | "";
        std::string sh = j["s"] | "";
        RNS::Bytes db, sb;
        if (!hexToBytes(dh, db) || !hexToBytes(sh, sb)) continue;
        m.destHash = db;
        m.sourceHash = sb;
        m.content = (const char*)(j["c"] | "");
        m.title = (const char*)(j["t"] | "");
        m.timestamp = j["ts"] | 0.0;
        _outQueue.push_back(m);
        if (_outQueue.size() >= kMaxOutQueue) break;
    }
    return true;
}
