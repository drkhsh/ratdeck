#pragma once

#include <Arduino.h>
#include <Bytes.h>
#include <Transport.h>
#include <Identity.h>
#include <Destination.h>
#include <Link.h>
#include <Resource.h>
#include <freertos/FreeRTOS.h>
#include <freertos/task.h>
#include "LXMFMessage.h"
#include <vector>
#include <string>
#include <map>
#include <deque>
#include <atomic>

class FlashStore;
class ReticulumManager;
class LXMFManager;

// Decoded from a propagation node's announce app_data (LXMRouter.py:307-319).
struct PropagationNode {
    RNS::Bytes destHash;          // 16-byte propagation destination hash
    std::string identityHex;      // 32-char identity hash hex (for path resolution)
    std::string name;             // metadata[b"name"] from announce, may be empty
    bool enabled = false;         // user toggled on
    bool accepting = true;        // app_data[2] node_state
    uint32_t transferLimitKb = 0; // app_data[3] per_transfer_limit
    uint32_t syncLimitKb = 0;     // app_data[4] per_sync_limit
    uint32_t stampCost = 0;       // app_data[5][0] PoW cost for outbound push
    int64_t  timebase = 0;        // app_data[1] node_timebase (unix seconds)

    unsigned long lastSyncMs = 0; // millis() — UI only, protocol is set-difference
    uint32_t messagesReceived = 0;
    uint32_t syncFailures = 0;
    unsigned long lastSeenMs = 0; // millis() of most recent announce
};

enum class PropSyncState : uint8_t {
    Idle = 0,
    Connecting = 1, // link establishment in progress
    Syncing   = 2, // RPC in flight
    Cooldown  = 3, // recent failure, backing off
};

class PropagationManager : public RNS::AnnounceHandler {
public:
    PropagationManager() : RNS::AnnounceHandler("lxmf.propagation") {}

    bool begin(ReticulumManager* rns, LXMFManager* lxmf, FlashStore* flash);
    void loop();

    // RNS::AnnounceHandler
    void received_announce(const RNS::Bytes& destination_hash,
                           const RNS::Identity& announced_identity,
                           const RNS::Bytes& app_data) override;

    bool addNode(const RNS::Bytes& destHash, const std::string& identityHex, const std::string& name);
    bool removeNode(const RNS::Bytes& destHash);
    bool enableNode(const RNS::Bytes& destHash, bool enabled);
    const std::vector<PropagationNode>& nodes() const { return _nodes; }

    void noteAnnounce(const RNS::Bytes& destHash, const std::string& identityHex,
                      const uint8_t* appData, size_t appDataLen);
    const std::vector<PropagationNode>& candidates() const { return _candidates; }
    bool promoteCandidate(const RNS::Bytes& destHash);

    // "haves" filter for /get RPCs — transient IDs we've already stored.
    void recordDeliveredId(const RNS::Bytes& transientId);
    bool isDeliveredId(const RNS::Bytes& transientId) const;

    // Manual "sync now" from settings UI.
    void requestSyncNow();

    PropSyncState state() const { return _state; }
    unsigned long lastSyncMs() const { return _lastSyncSuccessMs; }

    bool autoSyncEnabled() const { return _autoSyncEnabled; }
    void setAutoSyncEnabled(bool e);
    uint32_t syncIntervalSec() const { return _syncIntervalSec; }
    void setSyncIntervalSec(uint32_t s);

    bool autoPropagateOnFail() const { return _autoPropagateOnFail; }
    void setAutoPropagateOnFail(bool e);

    bool queueOutbound(const LXMFMessage& msg);
    int outboundQueueSize() const { return (int)_outQueue.size(); }

private:
    enum class SyncStep : uint8_t {
        Idle = 0,
        Resolving,    // waiting for path + Identity::recall to populate
        Linking,      // RNS::Link constructed, waiting for ACTIVE
        Listing,      // /get [None,None] in flight, server returns transient ids
        Fetching,     // /get [wants, [], kb] in flight, server returns blobs
        Purging,      // /get [None, haves] in flight (fire-and-forget)
        Sending,      // draining _outQueue over the active link
        Cooldown,     // recent failure, idling before next attempt
    };

    bool persist();
    bool load();
    bool persistDelivered();
    bool loadDelivered();
    void evictDelivered(unsigned long maxAgeMs = 7UL * 24UL * 3600UL * 1000UL);

    PropagationNode* findNode(const RNS::Bytes& destHash);
    PropagationNode* findCandidate(const RNS::Bytes& destHash);
    bool decodeAnnounceAppData(const uint8_t* data, size_t len, PropagationNode& out);

    void tickAutoSync();
    void startSyncFor(PropagationNode& node);
    void advance();
    void abortSync(const char* why);
    void completeSync();
    void issueListRequest();
    void issueFetchRequest();
    void issuePurgeRequest(const std::vector<RNS::Bytes>& transientIds);
    bool sendOneOutbound();           // returns true if a send was attempted
    bool persistOutQueue();
    bool loadOutQueue();

    static void onLinkEstablishedCb(RNS::Link& link);
    static void onLinkClosedCb(RNS::Link& link);
    static void onListResponseCb(const RNS::RequestReceipt& r);
    static void onListFailedCb(const RNS::RequestReceipt& r);
    static void onFetchResponseCb(const RNS::RequestReceipt& r);
    static void onFetchFailedCb(const RNS::RequestReceipt& r);
    static void onOutboundResourceConcludedCb(const RNS::Resource& resource);

    void handleLinkEstablished();
    void handleLinkClosed();
    void handleListResponse(const RNS::Bytes& payload);
    void handleListFailed();
    void handleFetchResponse(const RNS::Bytes& payload);
    void handleFetchFailed();

    ReticulumManager* _rns = nullptr;
    LXMFManager* _lxmf = nullptr;
    FlashStore* _flash = nullptr;

    std::vector<PropagationNode> _nodes;
    std::vector<PropagationNode> _candidates;

    // Transient ID (32-byte LXMF message hash) → first-seen millis(). Cap-bounded;
    // entries older than evict TTL are dropped on persist().
    std::map<std::string, unsigned long> _delivered;

    bool _autoSyncEnabled = false;
    bool _autoPropagateOnFail = false;
    uint32_t _syncIntervalSec = 600;
    std::deque<LXMFMessage> _outQueue;
    PropSyncState _state = PropSyncState::Idle;
    unsigned long _lastAutoSyncMs = 0;
    unsigned long _lastSyncSuccessMs = 0;
    bool _syncRequested = false;

    // Sync state machine. _activeNodeHash is the durable handle — looking up
    // via findNode() each tick avoids a dangling pointer if _nodes reallocates
    // (e.g. user promotes a candidate mid-sync via the settings UI).
    RNS::Bytes _activeNodeHash;
    PropagationNode* activeNode() {
        return _activeNodeHash.size() == 0 ? nullptr : findNode(_activeNodeHash);
    }
    RNS::Destination _activeDest{RNS::Type::NONE};
    RNS::Link _activeLink{RNS::Type::NONE};
    SyncStep _step = SyncStep::Idle;
    unsigned long _stepStartedMs = 0;
    uint8_t _resolveAttempts = 0;
    std::vector<RNS::Bytes> _wantsList; // 32-byte transient ids we want
    std::vector<RNS::Bytes> _havesList; // 32-byte transient ids we already have
    unsigned long _cooldownUntilMs = 0;

    // Holds the live Resource object for oversize outbound; prevents premature destruct.
    RNS::Resource _outboundResource{RNS::Type::NONE};
    bool _resourceInFlight = false;
    unsigned long _resourceStartedMs = 0;

    // Stamp PoW worker (LXStamper). Pinned to core 0 so LVGL on core 1 keeps
    // ticking. Atomics shuttle state across cores; main owns the buffers.
    enum class PowState : uint8_t { Idle = 0, Running = 1, Done = 2, Aborted = 3, Failed = 4 };
    TaskHandle_t          _powTask = nullptr;
    std::atomic<PowState> _powState{PowState::Idle};
    std::atomic<bool>     _powAbortFlag{false};
    std::atomic<uint64_t> _powAttempts{0};
    uint8_t               _powTransientId[32] = {};
    int                   _powCost = 0;
    uint8_t               _powResultStamp[32] = {};
    unsigned long         _powStartedMs = 0;
    std::vector<uint8_t>  _stampingLxmData;  // pre-stamp lxm_data for the in-flight msg
    static void           powTaskEntry(void* arg);
    void                  startPow(const uint8_t transientId[32], int cost);
    void                  cancelPow();
    void                  finalizeStampedSend();

    static PropagationManager* _activeInstance;

    static constexpr const char* kConfigPath = "/propagation.json";
    static constexpr const char* kDeliveredPath = "/propagation_delivered.json";
    static constexpr const char* kOutQueuePath = "/propagation_outbound.json";
    static constexpr size_t kMaxCandidates = 16;
    static constexpr size_t kMaxNodes = 8;
    static constexpr size_t kMaxDelivered = 512;
    static constexpr size_t kMaxOutQueue = 32;
};
