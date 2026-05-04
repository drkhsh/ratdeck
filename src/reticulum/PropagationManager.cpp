#include "PropagationManager.h"

#include "ReticulumManager.h"
#include "LXMFManager.h"
#include "storage/FlashStore.h"

#include <ArduinoJson.h>
#include <algorithm>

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

bool PropagationManager::begin(ReticulumManager* rns, LXMFManager* lxmf, FlashStore* flash) {
    _rns = rns;
    _lxmf = lxmf;
    _flash = flash;
    if (!_flash) {
        Serial.println("[PROP] no flash store — running unpersisted");
        return false;
    }
    load();
    Serial.printf("[PROP] begin: %d configured node(s), auto=%d interval=%us\n",
                  (int)_nodes.size(), _autoSyncEnabled ? 1 : 0, _syncIntervalSec);
    return true;
}

void PropagationManager::loop() {
    if (!_autoSyncEnabled && !_syncRequested) return;
    tickAutoSync();
}

void PropagationManager::tickAutoSync() {
    unsigned long now = millis();
    bool dueByInterval = _autoSyncEnabled &&
        (_lastAutoSyncMs == 0 || (now - _lastAutoSyncMs) >= (unsigned long)_syncIntervalSec * 1000UL);
    bool dueByRequest = _syncRequested;
    if (!dueByInterval && !dueByRequest) return;
    if (_state == PropSyncState::Connecting || _state == PropSyncState::Syncing) return;

    _syncRequested = false;
    _lastAutoSyncMs = now;

    for (auto& n : _nodes) {
        if (!n.enabled) continue;
        startSyncFor(n);
        return;  // one node at a time
    }
}

void PropagationManager::startSyncFor(PropagationNode& node) {
    Serial.printf("[PROP] sync stub for node %s (not yet implemented)\n",
                  bytesToHex(node.destHash).substr(0, 8).c_str());
    _state = PropSyncState::Idle;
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
                (void)inner;  // skip flexibility/peering_cost
                break;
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
