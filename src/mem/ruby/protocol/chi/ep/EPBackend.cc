#include "mem/ruby/protocol/chi/ep/EPBackend.hh"
#include "mem/ruby/system/Sequencer.hh"

#include <cstring>
#include <algorithm>
#include <array>
#include <cstdlib>
#include <sstream>
#include <fcntl.h>
#include <sys/mman.h>
#include <unistd.h>

#include "base/logging.hh"
#include "debug/RubyCHIGeneric.hh"
#include "debug/RubyEP.hh"
#include "mem/ruby/protocol/chi/ep/EPRNFController.hh"
#include "mem/ruby/protocol/chi/ep/MetaRNFController.hh"
#include "mem/ruby/protocol/chi/ep/UBAdapter.hh"
#include "mem/ruby/protocol/chi/ep/EPSNFController.hh"
#include "mem/ruby/protocol/CHI/CHIRequestType.hh"
#include "mem/ruby/system/RubySystem.hh"
#include "mem/ruby/structures/CacheMemory.hh"
#include "params/EPBackend.hh"
#include "sim/cur_tick.hh"
#include "sim/core.hh"

namespace gem5
{

namespace ruby
{

namespace
{

const char *
outerOpName(OuterReqType reqType, bool writeIntent)
{
    if (reqType == OuterReqType::GlobalReadShared)
        return "read_shared";
    return writeIntent ? "write_unique" : "read_unique";
}

const char *
outerGrantName(OuterGrantType grantType)
{
    switch (grantType) {
      case OuterGrantType::GlobalGrantShared: return "shared";
      case OuterGrantType::GlobalGrantExclusive: return "exclusive";
      case OuterGrantType::GlobalGrantModified: return "modified";
    }
    return "unknown";
}

uint64_t
makeRequesterReqId(int nodeId, uint64_t seq)
{
    return (static_cast<uint64_t>(nodeId & 0xff) << 56) |
           (seq & 0x00ffffffffffffffULL);
}

} // anonymous namespace

// Static registry for cross-node EPBackend routing (M6)
std::map<int, EPBackend*> EPBackend::_backendInstances;

EPBackend* EPBackend::getBackendInstance(int node_id)
{
    auto it = _backendInstances.find(node_id);
    return (it != _backendInstances.end()) ? it->second : nullptr;
}

EPBackend::EPBackend(const Params &p)
  : SimObject(p),
    _nodeId(p.node_id),
    _addrMap(p.num_nodes, p.num_sockets, cc::config::dsmSegmentBytes()),
    _metaRnf(p.meta_rnf),
    _numSockets(p.num_sockets),
    _ruby_system(p.ruby_system),
    _metadataPrivateBase(p.metadata_private_base),
    _metadataPrivateSize(p.metadata_private_size),
    _lastGrantDataBlock(64),  // cache line size = 64 bytes
    _lastGrantDataValid(false),
    _lastSideband{false, 0, 0, false, -1, -1, -1},
    _recallReceivedCount(0),
    _recallResponseSentCount(0),
    _writebackCount(0),
    _evictCount(0),
    _invalidationReceivedCount(0),
    _invalidationAckSentCount(0),
    _haEndpointEnabled(p.ha_endpoint_profile == "ha-vi" ||
                       p.ha_endpoint_profile == "ha"),
    _losslessOneWayClearEnabled(p.clear_profile == "lossless-oneway")
{
    const char *orderEnabled = std::getenv("EP_OUTER_ORDER");
    _outerOrderEnabled = orderEnabled && std::string(orderEnabled) == "1";
    const char *domain = std::getenv("EP_ORDER_DOMAIN");
    fatal_if(domain && std::string(domain) != "split-ISH" &&
             std::string(domain) != "wide-ISH", "Unknown EP_ORDER_DOMAIN");
    _wideIsh = domain && std::string(domain) == "wide-ISH";
    if (const char *session = std::getenv("M1_SESSION_ID"))
        _orderSession = std::strtoull(session, nullptr, 0);
    initOrderObservations();
    auto capacity = [](const char *name, size_t fallback) {
        const char *value = std::getenv(name);
        if (!value) return fallback;
        char *end = nullptr;
        const auto n = std::strtoull(value, &end, 0);
        fatal_if(!n || !end || *end || n > 1048576,
                 "Invalid bounded queue capacity %s=%s", name, value);
        return static_cast<size_t>(n);
    };
    _storeQueueCapacity = capacity("EP_STORE_QUEUE_CAPACITY", 64);
    _storeQueueTotalCapacity = capacity("EP_STORE_QUEUE_TOTAL_CAPACITY", 4096);
    const char *queueTc = std::getenv("EP_ORDER_TC");
    const bool queueTest = cc::testonly::enabled() && queueTc &&
        std::string(queueTc) == "262";
    // The tested per-line queue, not the surrounding order ledger, must be
    // the first admission limit. Keep real demand credits for unrelated work.
    _outerOrder = OuterOrderTracker(capacity("EP_ORDER_CAPACITY",
        queueTest ? std::max(size_t{128}, _storeQueueCapacity + 32) : 64),
        capacity("EP_ORDER_STREAM_CAPACITY", 4096), 32, 8, _wideIsh);
    // Ordered accesses require proof of Home consumption, including Clear.
    if (_outerOrderEnabled) _losslessOneWayClearEnabled = false;
    fatal_if(p.ha_endpoint_profile != "ubcc" &&
             p.ha_endpoint_profile != "ha-vi" &&
             p.ha_endpoint_profile != "ha",
             "EPBackend node_id=%d: unknown ha_endpoint_profile='%s' "
              "(expected 'ubcc' or 'ha-vi')", _nodeId,
               p.ha_endpoint_profile.c_str());
    fatal_if(p.clear_profile != "ack" &&
             p.clear_profile != "lossless-oneway",
             "EPBackend node_id=%d: unknown clear_profile='%s' "
             "(expected 'ack' or 'lossless-oneway')", _nodeId,
             p.clear_profile.c_str());
    fatal_if(_haEndpointEnabled && _losslessOneWayClearEnabled,
             "EPBackend node_id=%d: clear_profile='lossless-oneway' is only "
             "valid with ha_endpoint_profile='ubcc'", _nodeId);
    if (_numSockets < 1) {
        fatal("EPBackend node_id=%d: num_sockets=%d must be >= 1\n",
              _nodeId, _numSockets);
    }
    _ubAdapters.resize(_numSockets, nullptr);
    _epSnfs.resize(_numSockets, nullptr);  // v4-dual-socket: per-socket EP-SNF slots

    auto *ruby_system = p.ruby_system;

    // v4-dual-socket: Register legacy single adapter into slot 0 if provided.
    UBAdapter *legacyAdapter = p.ub_adapter;
    if (legacyAdapter) {
        registerAdapter(0, legacyAdapter);
    }
    // Socket-plane: register per-socket UBAdapters (index == socket_id). Passing
    // them as a VectorParam also makes each a child SimObject, so its init()
    // runs and binds its own ubio Port (ubio(node, socket)). Without this, only
    // socket 0's adapter was tree-attached and socket-1 traffic had no transport.
    for (int s = 0; s < (int)p.ub_adapters.size(); ++s) {
        if (p.ub_adapters[s])
            registerAdapter(s, p.ub_adapters[s]);
    }

    // M6: Register this EPBackend in the static cross-node routing registry
    _backendInstances[_nodeId] = this;

    // Phase 0: startup manifest — metadata DRAM range reporting
    inform(
        "[EPBACKEND-MANIFEST] node=%d num_sockets=%d "
        "metadata_dram_base=0x%lx metadata_dram_total=%lu MiB "
        "per_socket=%lu MiB\n",
        _nodeId, _numSockets,
        _metadataPrivateBase,
        _metadataPrivateSize / (1024 * 1024),
        (_metadataPrivateSize / _numSockets) / (1024 * 1024));
    inform("[EPBACKEND-PROFILE] node=%d ha_endpoint_profile=%s "
           "clear_profile=%s reliability=%s\n", _nodeId,
           p.ha_endpoint_profile.c_str(), p.clear_profile.c_str(),
            _losslessOneWayClearEnabled ? "eventual-delivery" : "clear-ack");
    inform("[ORDER-MANIFEST] node=%d enabled=%d domain=%s capacity=%lu "
           "store_capacity=%lu store_total_capacity=%lu session=%lu\n",
           _nodeId, _outerOrderEnabled, _wideIsh ? "wide-ISH" : "split-ISH",
           _outerOrder.capacity(), _storeQueueCapacity,
           _storeQueueTotalCapacity, _orderSession);
}

// v4-dual-socket: per-socket EP-SNF registration (§3.6)
void
EPBackend::registerEpSnf(int socketId, EPSNFController *ctrl)
{
    if (socketId < 0) {
        fatal("EPBackend node_id=%d: registerEpSnf socketId=%d < 0\n",
              _nodeId, socketId);
    }
    if (socketId >= (int)_epSnfs.size()) {
        _epSnfs.resize(socketId + 1, nullptr);
    }
    if (_epSnfs[socketId] && _epSnfs[socketId] != ctrl) {
        fatal("EPBackend node_id=%d: registerEpSnf socket=%d already has "
              "different controller (old=%p new=%p)\n",
              _nodeId, socketId, (void*)_epSnfs[socketId], (void*)ctrl);
    }
    _epSnfs[socketId] = ctrl;
    if (_numSockets < (int)_epSnfs.size())
        _numSockets = _epSnfs.size();

    if (_ubAdapters.size() > (size_t)socketId && _ubAdapters[socketId]) {
        if (_verboseLog) {
        DPRINTF(RubyEP, "[WIRE] node=%d wiring adapter[%d]->snf callback\n",
                _nodeId, socketId);
        }
        _ubAdapters[socketId]->setOnResponseWired([this, socketId]{
            if (_verboseLog) {
            DPRINTF(RubyEP, "[RSP-FIRE] node=%d socket=%d scheduling EPSNF wakeup\n",
                    _nodeId, socketId);
            }
            if (socketId < (int)_epSnfs.size() && _epSnfs[socketId])
                _epSnfs[socketId]->scheduleEvent(Cycles(1));
        });
    }
}

EPSNFController*
EPBackend::getEpSnf(int socketId) const
{
    if (socketId >= 0 && socketId < (int)_epSnfs.size())
        return _epSnfs[socketId];
    return nullptr;
}

EPBackend::~EPBackend()
{
    // M6: Deregister from cross-node routing registry
    _backendInstances.erase(_nodeId);
}

/**
 * Forward declare the M4 self-test entry point (defined in M4SelfTest.cc).
 */
void m4SelfTest_run(EPBackend*);

/**
 * Forward declare the M5 self-test entry point (defined in M5SelfTest.cc).
 */
void m5SelfTest_run(EPBackend*);

/**
 * Forward declare the M6 self-test entry point (defined in M6SelfTest.cc).
 */
void m6SelfTest_run(EPBackend*);

/**
 * Forward declare the M7 self-test entry point (defined in M7SelfTest.cc).
 */
void m7SelfTest_run(EPBackend*);

/**
 * Forward declare the M8 self-test entry point (defined in M8SelfTest.cc).
 */
void m8SelfTest_run(EPBackend*);

void m9SelfTest_run(EPBackend*);


void
EPBackend::init()
{
    SimObject::init();
    registerExitCallback([this] { printOuterOrderState(true); });

    if (!_metaRnf) {
        _metaRnf = MetaRNFController::getInstance(_nodeId, 0);
    }

    // v4-dual-socket: Wire UBCC to UBIOModule *via each socket's adapter.
    // For single-socket (legacy), only index 0 is used.
    for (int s = 0; s < _numSockets; s++) {
        UBAdapter *adapter = getUBAdapter(s);
        if (adapter) {
            adapter->bindBackend(this);
        }
    }

    // Wire UBAdapter -> EPSNF response wakeup
    for (int s = 0; s < _numSockets; s++) {
        UBAdapter *adapter = getUBAdapter(s);
        EPSNFController *snf = getEpSnf(s);
        if (adapter && snf) {
            adapter->setOnResponseWired([this, snf]{
                if (_verboseLog)
                    DPRINTF(RubyEP, "[RSP-FIRE] scheduling EPSNF wakeup\n");
                snf->scheduleEvent(Cycles(1));
            });
        }
    }

    // v4-dual-socket: EP-SNF completeness check (§3.6 change 3)
    for (int s = 0; s < _numSockets; ++s) {
        fatal_if(_epSnfs[s] == nullptr,
                 "EPBackend node_id=%d: missing EP-SNF for socket %d", _nodeId, s);
    }

}

void
EPBackend::wakeup()
{
    for (int s = 0; s < _numSockets; ++s) {
        UBAdapter *adapter = getUBAdapter(s);
        if (adapter && adapter->port())
            adapter->wakeup();
    }
    serviceOuterOrder();
}

int
EPBackend::requestHAPermission(uint64_t linePa, HAOperation operation,
                                 uint64_t permissionEpoch,
                                 uint64_t byteMask, const uint8_t *writeData,
                                 int dstNode,
                                int dstSocket, uint64_t &ioReqId,
                                 UBHAPermissionRespBody &outResp,
                                 int sourceSocket, bool fullLineValid,
                                 const cc::order::Stamp &order)
{
    UBAdapter *adapter = getUBAdapter(sourceSocket);
    if (!adapter)
        return -1;
    return adapter->sendHAPermissionReq(
        linePa, operation, permissionEpoch, byteMask, writeData,
        dstNode, dstSocket,
        ioReqId, outResp, fullLineValid, order);
}

bool
EPBackend::resolveHAStoreTarget(uint64_t localLinePa, int sourceSocket,
                                 uint64_t &homeLinePa, int &homeNode,
                                 int &homeSocket,
                                 uint64_t &permissionEpoch) const
{
    if (!_haEndpointEnabled || sourceSocket < 0 ||
        sourceSocket >= _numSockets) {
        return false;
    }

    // EP-SNF can receive either the requester's DSM PA view or an already
    // translated peer/home view. Route from the PA's actual encoded source so
    // the HAPermissionReq reaches the matching HomeVI node/socket controller.
    int paViewNode = _nodeId;
    if (!_addrMap.isDsm(paViewNode, localLinePa)) {
        paViewNode = _addrMap.srcNodeId(localLinePa);
        if (paViewNode < 0 || paViewNode >= _addrMap.numNodes() ||
            !_addrMap.isDsm(paViewNode, localLinePa)) {
            return false;
        }
    }
    homeNode = _addrMap.homeNode(paViewNode, localLinePa);
    homeSocket = _addrMap.homeSocket(paViewNode, localLinePa);
    if (homeNode < 0 || homeSocket < 0)
        return false;
    homeLinePa = _addrMap.buildDsmPA(
        homeNode, homeNode, _addrMap.dsmOffset(localLinePa), homeSocket);
    permissionEpoch = 0;
    auto it = _haRequesterLines.find({sourceSocket, localLinePa});
    if (it != _haRequesterLines.end())
        permissionEpoch = it->second.epoch;
    return true;
}

bool
EPBackend::acknowledgeHAPermission(uint64_t linePa, HAOperation operation,
                                   HAStatus status, uint64_t permissionEpoch,
                                   int dstNode, int dstSocket, uint64_t reqId,
                                   int sourceSocket)
{
    UBAdapter *adapter = getUBAdapter(sourceSocket);
    return adapter && adapter->sendHAPermissionAck(
        linePa, operation, status, permissionEpoch, dstNode, dstSocket, reqId);
}

void
EPBackend::recordHAInstall(uint64_t localLinePa, HAOperation operation,
                           uint64_t permissionEpoch, int homeNode,
                           uint64_t reqId, int sourceSocket)
{
    fatal_if(sourceSocket < 0 || sourceSocket >= _numSockets,
             "EPBackend node_id=%d: invalid HA install socket=%d PA=0x%lx",
             _nodeId, sourceSocket, localLinePa);
    // Private copies were revoked before the architectural store callback.
    // Only endpoint metadata remains to be retired at InstallAck.
    if (operation == HAOperation::Write) {
        for (int socket = 0;
             socket < static_cast<int>(_haDataCachesBySocket.size()); ++socket) {
            if (socket == sourceSocket)
                continue;
            _haRequesterLines.erase({socket, localLinePa});
        }
    }
    RequesterLineEntry entry{};
    entry.lineAddr = localLinePa;
    entry.state = operation == HAOperation::Write
        ? RequesterLineState::R_M : RequesterLineState::R_S;
    entry.pendingReq = operation == HAOperation::Write
        ? OuterReqType::GlobalReadUnique : OuterReqType::GlobalReadShared;
    entry.epoch = permissionEpoch;
    entry.reqId = reqId;
    entry.writeIntent = operation == HAOperation::Write;
    entry.homeNode = homeNode;
    entry.outerStartTick = 0;
    _haRequesterLines[{sourceSocket, localLinePa}] = entry;
    // A completed HA install means this node really holds the line (allocating
    // read or write). Record node residency so a later owner recall is served
    // by the real cache hierarchy instead of short-circuiting to no-data.
    _haNodeResident.insert(localLinePa);
}

bool
EPBackend::haBaseReadPending(Addr localLinePa) const
{
    if (!_haEndpointEnabled)
        return false;
    for (const auto &item : _haRemoteMisses)
        if (std::get<0>(item.first) == localLinePa &&
            item.second.reqId && !item.second.awaitingInstall)
            return true;
    return false;
}

bool
EPBackend::prepareHAWritePublication(Addr localLinePa, CacheMemory *writer)
{
    fatal_if(!_haEndpointEnabled || !writer,
             "HA publication requires an HA writer cache");
    // Block new CPU requests while already admitted local hits drain. Do not
    // release an entry owned by a live SLICC TBE, and never wait on the writer.
    _haInvalidationPending.insert(localLinePa);
    for (const auto &caches : _haDataCachesBySocket)
        for (CacheMemory *cache : caches) {
            if (cache == writer)
                continue;
            auto *entry = cache->lookup(localLinePa);
            if (entry && entry->getPermission() == AccessPermission_Busy)
                return false;
        }
    for (const auto &caches : _haDataCachesBySocket)
        for (CacheMemory *cache : caches) {
            if (cache != writer && cache->isTagPresent(localLinePa))
                cache->deallocate(localLinePa);
        }
    for (auto *seq : _atomicSequencers)
        if (seq->getDataCache() != writer)
            seq->seInvalidateReservation(localLinePa);
    _haInvalidationPending.erase(localLinePa);
    return true;
}

bool
EPBackend::sendDrainArrive(uint32_t mask, uint32_t seq, int sourceSocket)
{
    UBAdapter *adapter = getUBAdapter(sourceSocket);
    if (!adapter)
        return false;
    adapter->sendDrainArrive(mask, seq, sourceSocket);
    return true;
}

void
EPBackend::registerHADataCache(int sourceSocket, CacheMemory *cache)
{
    fatal_if(sourceSocket < 0 || sourceSocket >= _numSockets,
             "EPBackend node_id=%d: invalid HA cache socket=%d",
             _nodeId, sourceSocket);
    if (!cache)
        return;
    if (_haDataCachesBySocket.size() < static_cast<size_t>(_numSockets))
        _haDataCachesBySocket.resize(_numSockets);
    auto &caches = _haDataCachesBySocket[sourceSocket];
    if (std::find(caches.begin(), caches.end(), cache) == caches.end())
        caches.push_back(cache);
}

void
EPBackend::observeHAHomeFinal(Addr localLinePa, int homeSocket, bool present)
{
    if (!_haEndpointEnabled || !isDsmAddrCrossNode(localLinePa))
        return;
    // HN final I follows dirty persistence and absence of every upstream
    // holder, unlike an L1 replacement. Retire endpoint metadata here. The
    // fixed-size Home bitmap conservatively retains its lease until a coherent
    // probe; never emit an unversioned release that could clear a newer grant.
    if (!present) {
        _haNodeResident.erase(localLinePa);
        for (int socket = 0; socket < _numSockets; ++socket)
            _haRequesterLines.erase({socket, localLinePa});
    } else {
        _haNodeResident.insert(localLinePa);
    }
    std::vector<HARemoteMissKey> installed;
    for (const auto &item : _haRemoteMisses) {
        if (std::get<0>(item.first) == localLinePa &&
            item.second.homeSocket == homeSocket && item.second.awaitingInstall)
            installed.push_back(item.first);
    }
    for (const auto &key : installed)
        completeHARemoteGrant(std::get<0>(key), std::get<2>(key),
                             std::get<3>(key), std::get<1>(key));
}

void
EPBackend::invalidateHADataCaches(uint64_t localLinePa,std::function<void()> completion)
{
    // HA-only helper. HA residency (`_haNodeResident`) is tracked per node,
    // but the real data caches are registered per socket. A node-wide recall
    // or invalidate must therefore drop the line from every socket of this
    // node, not only the socket that happened to deliver the outer message;
    // otherwise a sibling socket keeps a stale copy and later local reads
    // observe old data (exposed on dual-socket nodes). No HA data cache is
    // registered outside the HA endpoint profile, so an empty table is a no-op.
    _haInvalidationPending.insert(localLinePa);
    bool debugHadCopy=false;
    for(const auto &caches:_haDataCachesBySocket) for(CacheMemory *cache:caches)
        debugHadCopy |= cache->isTagPresent(localLinePa);
    // The HN proxy can be absent while a CPU-local LoadHit still owns its
    // CacheEntry/TBE. Never free that entry from an external callback: stop
    // new same-line demand and let the current local transaction publish first.
    for(const auto &caches:_haDataCachesBySocket) for(CacheMemory *cache:caches) {
        auto *entry=cache->lookup(localLinePa);
        if(entry && entry->getPermission()==AccessPermission_Busy) {
            auto *retry=new EventFunctionWrapper([this,localLinePa,completion] {
                invalidateHADataCaches(localLinePa,completion);
            },"HA cache invalidation drain",true);
            schedule(retry,curTick()+1000);
            return;
        }
    }
    for (const auto &caches : _haDataCachesBySocket) {
        for (CacheMemory *cache : caches) {
            if (cache->isTagPresent(localLinePa))
                cache->deallocate(localLinePa);
        }
    }
    for(auto *seq:_atomicSequencers) {
        seq->traceLLSCControl(localLinePa,0,"ha_cache_invalidate",0,_nodeId,0,debugHadCopy,curTick(),curTick());
        seq->seInvalidateReservation(localLinePa);
    }
    _haInvalidationPending.erase(localLinePa);
    if(completion) completion();
}

bool
EPBackend::hasHADataCacheLine(int sourceSocket, uint64_t localLinePa) const
{
    if (sourceSocket < 0 ||
        sourceSocket >= static_cast<int>(_haDataCachesBySocket.size())) {
        return false;
    }
    for (const CacheMemory *cache : _haDataCachesBySocket[sourceSocket]) {
        if (cache->isTagPresent(localLinePa))
            return true;
    }
    return false;
}

bool
EPBackend::readHADataCacheLine(int sourceSocket, uint64_t localLinePa,
                               DataBlock &data) const
{
    if (sourceSocket < 0 ||
        sourceSocket >= static_cast<int>(_haDataCachesBySocket.size())) {
        return false;
    }
    bool found = false;
    for (CacheMemory *cache : _haDataCachesBySocket[sourceSocket]) {
        AbstractCacheEntry *entry = cache->lookup(localLinePa);
        if (!entry)
            continue;
        const AccessPermission permission = entry->getPermission();
        if (permission != AccessPermission_Read_Only &&
            permission != AccessPermission_Read_Write) {
            continue;
        }
        const DataBlock &candidate = entry->getDataBlk();
        if (found) {
            fatal_if(std::memcmp(data.getData(0, 64),
                                 candidate.getData(0, 64), 64) != 0,
                     "EPBackend node_id=%d: conflicting HA L1 copies "
                     "socket=%d PA=0x%lx", _nodeId, sourceSocket,
                     localLinePa);
        } else {
            data = candidate;
            found = true;
        }
    }
    return found;
}

int
EPBackend::requestHAPresenceProbe(uint64_t linePa, HAProbeAction action,
                                   uint64_t expectedEpoch, int dstNode,
                                   int dstSocket, uint64_t &ioReqId,
                                   UBHAPresenceProbeRespBody &outResp,
                                   int sourceSocket)
{
    UBAdapter *adapter = getUBAdapter(sourceSocket);
    if (!adapter)
        return -1;
    return adapter->sendHAPresenceProbeReq(
        linePa, action, expectedEpoch, dstNode, dstSocket, ioReqId, outResp);
}

void
EPBackend::handleHAPresenceProbeRequest(const CoherenceMessage &request,
                                         UBAdapter *sourceAdapter)
{
    if (!_haEndpointEnabled || !_epRnfCtrl || !sourceAdapter) {
        UBHAPresenceProbeRespBody body;
        body.action = request.b.haPresenceProbeReq.action;
        body.status = _haEndpointEnabled ? HAStatus::RetryableBusy
                                         : HAStatus::Denied;
        sourceAdapter->sendHAPresenceProbeResp(request, body);
        return;
    }

    const HAProbeKey key{
        request.h.srcNode, request.h.srcSocket, request.h.reqId,
        request.h.seqNum, request.h.homeLinePa,
        static_cast<uint8_t>(request.b.haPresenceProbeReq.action),
        request.b.haPresenceProbeReq.expectedEpoch};
    auto done = _haCompletedProbeResponses.find(key);
    if (done != _haCompletedProbeResponses.end()) {
        sourceAdapter->sendHAPresenceProbeResp(
            request, done->second.b.haPresenceProbeResp);
        return;
    }
    if (_haPendingProbes.count(key))
        return;

    const uint64_t localPa = request.h.localLinePa != 0
                                 ? request.h.localLinePa
                                 : request.h.homeLinePa;
    const int targetSocket = sourceAdapter->socketId();
    HAPendingProbe pending;
    pending.request = request;
    pending.adapter = sourceAdapter;
    _haPendingProbes.emplace(key, pending);

    const auto requester = _haRequesterLines.find({targetSocket, localPa});
    const uint64_t observedEpoch = requester == _haRequesterLines.end()
        ? 0 : requester->second.epoch;
    const bool present = _haNodeResident.count(localPa) != 0;

    auto complete = [this, key, reqId = request.h.reqId, localPa,
                      targetSocket, observedEpoch, present](bool ok) {
        auto it = _haPendingProbes.find(key);
        if (it == _haPendingProbes.end())
            return;
        UBHAPresenceProbeRespBody body;
        body.action = it->second.request.b.haPresenceProbeReq.action;
        body.status = ok ? HAStatus::Ok : HAStatus::RetryableBusy;
        body.present = ok && present ? 1 : 0;
        body.observedEpoch = observedEpoch;

        CoherenceMessage saved;
        saved.b.haPresenceProbeResp = body;
        _haCompletedProbeResponses[key] = saved;
        // Keep duplicate-request replay bounded. Entries are only an at-most-
        // once response cache, not protocol state.
        if (_haCompletedProbeResponses.size() > 1024)
            _haCompletedProbeResponses.erase(_haCompletedProbeResponses.begin());
        const uint64_t expectedEpoch =
            it->second.request.b.haPresenceProbeReq.expectedEpoch;
        it->second.adapter->sendHAPresenceProbeResp(it->second.request, body);
        inform("[HA-PROBE-COMPLETE] node=%d socket=%d reqId=%lu PA=0x%lx action=%s "
               "status=%s present=%d observedEpoch=%lu expectedEpoch=%lu\n",
               _nodeId, targetSocket, reqId, localPa,
               haProbeActionName(body.action),
               haStatusName(body.status), body.present ? 1 : 0,
               body.observedEpoch, expectedEpoch);
        _haPendingProbes.erase(it);
    };

    // Query reports pre-existing cache presence and must not fetch an absent
    // line. Validate invalidates only a matching observed epoch.
    if (request.b.haPresenceProbeReq.action == HAProbeAction::Query) {
        complete(true);
    } else if (request.b.haPresenceProbeReq.action == HAProbeAction::Validate) {
        if (!present || observedEpoch !=
                request.b.haPresenceProbeReq.expectedEpoch) {
            complete(true);
        } else {
            _epRnfCtrl->startCleanUnique(
                localPa, [this, targetSocket, localPa,
                          complete = std::move(complete)](bool ok) mutable {
                    if(ok) invalidateHADataCaches(localPa,[complete]{ complete(true); });
                    else complete(false);
                }, targetSocket);
        }
    } else {
        complete(false);
    }
}

void
EPBackend::handleHAPermissionRequest(const CoherenceMessage &request,
                                      UBAdapter *sourceAdapter)
{
    // Permission policy intentionally remains outside generic CHI/SLICC in
    // this change.  Until the later per-store hook consumes requestHAPermission,
    // an unsolicited peer request receives a typed terminal response rather
    // than being dropped or accidentally granted from requester bookkeeping.
    UBHAPermissionRespBody body;
    body.operation = request.b.haPermissionReq.operation;
    body.permissionEpoch = request.b.haPermissionReq.permissionEpoch;
    body.status = _haEndpointEnabled ? HAStatus::Denied
                                     : HAStatus::InvalidArgument;
    sourceAdapter->sendHAPermissionResp(request, body);
}

bool
EPBackend::checkAddr(uint64_t pa) const
{
    // Q2 WORKAROUND: Accept cross-node PAs from the HN-F or RNF
    // that may arrive with the source node's PA instead of the
    // local node's PA.
    if (isDsmAddrCrossNode(pa)) {
        int h = homeNodeCrossNode(pa);
        // Local DSM is fine; remote DSM is also accepted with warning.
        if (h == _nodeId || h >= 0) {
            if (h != _nodeId) {
                DPRINTF(RubyCHIGeneric,
                        "EPBackend node_id=%d: cross-node DSM access "
                        "PA=0x%lx home_node=%d accepted (Q2 workaround)\n",
                        _nodeId, pa, h);
            }
            return true;
        }
    }
    fatal("EPBackend node_id=%d: forbidden non-DSM access PA=0x%lx",
          _nodeId, pa);
    return false;
}

bool
EPBackend::checkDsmAddr(uint64_t pa) const
{
    if (_addrMap.isDsm(_nodeId, pa))
        return true;

    // Q2 WORKAROUND: Accept the PA if it's a valid DSM address in any
    // node's view (by checking the srcNodeId from the PA).  The HN-F
    // may send ReadNoSnp to a remote EP_SNF with the home node's PA
    // instead of the target node's PA.  This workaround accepts such
    // cross-node PAs, translating the home-node check.
    int src_node = _addrMap.srcNodeId(pa);
    if (src_node >= 0 && src_node < _addrMap.numNodes()) {
        if (_addrMap.isDsm(src_node, pa)) {
            DPRINTF(RubyCHIGeneric,
                    "EPBackend node_id=%d: cross-node DSM PA=0x%lx "
                    "src_node=%d accepted (Q2 workaround)\n",
                    _nodeId, pa, src_node);
            return true;
        }
    }

    fatal("EPBackend node_id=%d: non-DSM address on EP path PA=0x%lx",
          _nodeId, pa);
    return false;
}

// Q2 WORKAROUND: Helper to check if a PA is a valid DSM address
// in the receiving node's view OR in its source node's view.
// Used by handleRemoteMiss, writeback, evict paths that may receive
// cross-node PAs from the HN-F.
bool
EPBackend::isDsmAddrCrossNode(uint64_t pa) const
{
    if (_addrMap.isDsm(_nodeId, pa))
        return true;
    int src_node = _addrMap.srcNodeId(pa);
    if (src_node >= 0 && src_node < _addrMap.numNodes())
        return _addrMap.isDsm(src_node, pa);
    return false;
}

// Q2 WORKAROUND: Compute home node for a PA that may be in a
// different node's PA space.  Falls back to srcNodeId→isDsm check.
int
EPBackend::homeNodeCrossNode(uint64_t pa) const
{
    if (_addrMap.isDsm(_nodeId, pa))
        return _addrMap.homeNode(_nodeId, pa);
    int src_node = _addrMap.srcNodeId(pa);
    if (src_node >= 0 && src_node < _addrMap.numNodes() &&
        _addrMap.isDsm(src_node, pa))
        return _addrMap.homeNode(src_node, pa);
    return -1;
}

bool
EPBackend::isDsmAddr(uint64_t pa) const
{
    return _addrMap.isDsm(_nodeId, pa);
}

uint64_t
EPBackend::getEpRnfSnoopCount() const
{
    return _epRnfSnoopCount;
}

void
EPBackend::resetEpRnfSnoopCount()
{
    _epRnfSnoopCount = 0;
}

void
EPBackend::incrementEpRnfSnoopCount()
{
    _epRnfSnoopCount++;
}

// ---- M5: Remote Miss Request Dispatch ----

int
EPBackend::handleRemoteMiss(uint64_t line_pa, int neededPerm, bool writeIntent,
                             int& outHomeNode)
{
    // v4-dual-socket: default ingressSocket=0 for backward compat.
    // Callers should use the overload with ingressSocket parameter.
    return handleRemoteMiss(line_pa, neededPerm, writeIntent,
                             0, outHomeNode);
}

int
EPBackend::handleRemoteMiss(uint64_t line_pa, int neededPerm, bool writeIntent,
                              int ingressSocket,
                              int& outHomeNode, const cc::order::Stamp &order)
{
    DPRINTF(RubyCHIGeneric,
            "EPBackend node_id=%d: handleRemoteMiss PA=0x%lx "
            "neededPerm=%d writeIntent=%d\n",
            _nodeId, line_pa, neededPerm, writeIntent);

    // Validate: neededPerm must be 0 (Shared) or 1 (Unique)
    if (neededPerm != 0 && neededPerm != 1) {
        fatal("EPBackend node_id=%d: invalid neededPerm=%d "
              "(must be 0 or 1) for PA=0x%lx\n",
              _nodeId, neededPerm, line_pa);
    }

    // Validate: Shared + true is illegal
    if (neededPerm == 0 && writeIntent) {
        fatal("EPBackend node_id=%d: illegal sideband combination "
              "Shared+writeIntent=true for PA=0x%lx\n",
              _nodeId, line_pa);
    }

    // Validate DSM address (Q2: accept cross-node PAs)
    if (!isDsmAddrCrossNode(line_pa)) {
        fatal("EPBackend node_id=%d: non-DSM address on remote miss path "
              "PA=0x%lx\n", _nodeId, line_pa);
    }

    int homeNode = homeNodeCrossNode(line_pa);
    if (homeNode < 0) {
        fatal("EPBackend node_id=%d: invalid home node %d for PA=0x%lx\n",
              _nodeId, homeNode, line_pa);
    }
    // Q2: Local DSM lines are now routed through EP_SNF (before dl_snf),
    // so UBCC directory is consulted for recall handling.  Process
    // normally through UBCC instead of skipping.
    // (Previously: local DSM was skipped with return -2, but this
    //  caused the HN-F to deadlock waiting for CompData.)
    outHomeNode = homeNode;

    // v4-dual-socket: derive homeSocket from PA encoding.
    // With num_sockets=1, this always returns 0.
    int homeSocket = _addrMap.homeSocket(_nodeId, line_pa);
    if (homeSocket < 0) homeSocket = 0;

    // Socket-plane model: the request egresses via its ingress socket's own
    // UBAdapter, which binds to ubio(node, ingressSocket). Each socket has its
    // own Port, so cross-socket DSM reads reach the correct plane's ubio.
    int adapterIdx = (ingressSocket >= 0 && ingressSocket < _numSockets)
                         ? ingressSocket : 0;
    UBAdapter *adapter = getUBAdapter(adapterIdx);
    if (!adapter) {
        fatal("EPBackend node_id=%d: no UBAdapter for socket %d\n",
              _nodeId, adapterIdx);
    }

    // Translate PA from requester's view to the home (node, socket) view.
    // The homeSocket MUST be encoded into the home PA so it lands in the home
    // plane's DSM segment; otherwise the message's dstSocket (=homeSocket) and
    // its homeLinePa disagree and it is routed to the wrong plane's ubio.
    uint64_t offset = _addrMap.dsmOffset(line_pa);
    uint64_t homePa = _addrMap.buildDsmPA(homeNode, homeNode, offset, homeSocket);

    auto pendingRead = _pendingReadTxns.find(homePa);
    if (pendingRead != _pendingReadTxns.end()) {
        PendingReadTxn &txn = pendingRead->second;
        if (txn.localLinePa != line_pa || txn.sourceAdapter != adapterIdx ||
            txn.neededPerm != neededPerm || txn.writeIntent != writeIntent) {
            inform("[PENDING-READ-CONFLICT] node=%d homePa=0x%lx "
                   "activeLocalPa=0x%lx incomingLocalPa=0x%lx "
                   "activeSocket=%d incomingSocket=%d activeReqId=%lu\n",
                   _nodeId, homePa, txn.localLinePa, line_pa,
                   txn.sourceAdapter, adapterIdx, txn.reqId);
            return -2;
        }
        ++txn.retryCount;
        const bool retryPower =
            (txn.retryCount & (txn.retryCount - 1)) == 0;
        const bool normalSample = txn.retryCount == 1 ||
                                  txn.retryCount == 8 ||
                                  txn.retryCount == 64 ||
                                  txn.retryCount == 256;
        const bool highRetrySample = retryPower && txn.retryCount >= 1024;
        if (normalSample || highRetrySample) {
            DPRINTF(RubyEP,
                    "[PENDING-READ-HIT] node=%d localPa=0x%lx homePa=0x%lx "
                    "sourceSocket=%d reqId=%lu retry=%lu\n",
                    _nodeId, line_pa, homePa, adapterIdx, txn.reqId,
                    txn.retryCount);
        }
    }

    DPRINTF(RubyCHIGeneric,
            "EPBackend node_id=%d: translating PA 0x%lx -> home PA 0x%lx "
            "homeNode=%d homeSocket=%d ingressSocket=%d offset=0x%lx\n",
            _nodeId, line_pa, homePa, homeNode, homeSocket, ingressSocket, offset);

    // HA endpoint path.  EP-SNF ReadNoSnp traffic bypasses the CPU Sequencer,
    // so it must perform the HA transaction here, before touching any legacy
    // requester-line, ReadReq, grant-handshake, or Clear state.
    //
    // Even when CHI asks for a Unique fill, this transaction only obtains the
    // 64-byte base line.  It is intentionally a HA Read: EP-SNF does not have
    // the architectural store bytes, and manufacturing a HA Write here would
    // both persist incorrect data and let a reusable CHI Unique fill stand in
    // for the mandatory per-store HA Write gate in Sequencer.  The later store
    // therefore still performs its own HA Write with the final line contents.
    if (_haEndpointEnabled) {
        const HARemoteMissKey key{line_pa, adapterIdx, neededPerm, writeIntent};
        auto [ctxIt, inserted] = _haRemoteMisses.try_emplace(key);
        HARemoteMissContext &ctx = ctxIt->second;
        if (inserted) {
            ctx.homePa = homePa;
            ctx.homeNode = homeNode;
            ctx.homeSocket = homeSocket;
            ctx.sourceSocket = adapterIdx;
            ctx.operation = HAOperation::Read;

            // There is deliberately no requester-line allocation in HA mode.
            // If older non-HA state exists, its epoch is only an echoed wire
            // field and conveys no reusable HA write authorization.
            auto requester = _haRequesterLines.find({adapterIdx, line_pa});
            if (requester != _haRequesterLines.end())
                ctx.permissionEpoch = requester->second.epoch;
        } else {
            fatal_if(ctx.homePa != homePa || ctx.homeNode != homeNode ||
                         ctx.homeSocket != homeSocket ||
                         ctx.sourceSocket != adapterIdx,
                     "EPBackend node_id=%d: HA remote-miss context changed "
                     "PA=0x%lx", _nodeId, line_pa);
        }

        // A successful result is returned exactly once to EPSNF, which then
        // consumes _pendingGrantData and eventually calls the completion hook.
        // A duplicate CHI request with identical semantics waits behind that
        // installation instead of polling an already-consumed response or
        // receiving the first request's data without its own HA transaction.
        if (ctx.awaitingInstall)
            return -2;

        UBHAPermissionRespBody response;
        const int status = requestHAPermission(
            ctx.homePa, ctx.operation, ctx.permissionEpoch, 0, nullptr,
            ctx.homeNode, ctx.homeSocket, ctx.reqId, response,
            ctx.sourceSocket, false, order);
        if (status == -2)
            return -2;
        if (status < 0)
            return -1;

        fatal_if(status != 1,
                 "EPBackend node_id=%d: invalid HA permission result %d "
                 "PA=0x%lx", _nodeId, status, line_pa);
        fatal_if(response.operation != ctx.operation,
                 "EPBackend node_id=%d: HA permission operation mismatch "
                 "PA=0x%lx got=%s expected=%s", _nodeId, line_pa,
                 haOperationName(response.operation),
                 haOperationName(ctx.operation));
        fatal_if(response.permissionEpoch != ctx.permissionEpoch,
                 "EPBackend node_id=%d: HA permission epoch mismatch "
                 "PA=0x%lx got=%lu expected=%lu", _nodeId, line_pa,
                 response.permissionEpoch, ctx.permissionEpoch);

        if (response.status == HAStatus::RetryableBusy) {
            // UBAdapter consumed the terminal busy response.  Reset only the
            // wire ID; retaining the keyed context makes the next retry a safe
            // fresh request with unchanged address/socket/semantics.
            ctx.reqId = 0;
            return -2;
        }
        fatal_if(response.status != HAStatus::Ok,
                 "EPBackend node_id=%d: HA permission denied PA=0x%lx "
                 "status=%s", _nodeId, line_pa,
                 haStatusName(response.status));
        fatal_if(!response.hasData,
                 "EPBackend node_id=%d: successful HA Read lacks 64-byte "
                 "data PA=0x%lx", _nodeId, line_pa);

        DataBlock block(64);
        block.setData(response.data, 0, 64);
        _lastGrantDataBlock = block;
        _lastGrantDataValid = true;
        _lastGrantDataSource = GrantDataSource::HomeMemory;
        PendingGrantData &pending = _pendingGrantData[line_pa];
        pending.data = block;
        pending.source = GrantDataSource::HomeMemory;
        pending.valid = true;
        ctx.awaitingInstall = true;

        // This is CHI fill privilege only.  In particular, Unique maps to UC
        // CompData but does not create R_E/R_M or reusable Home write authority.
        return static_cast<int>(neededPerm == 0
            ? OuterGrantType::GlobalGrantShared
            : OuterGrantType::GlobalGrantExclusive);
    }

    // Map sideband to outer request type
    OuterReqType reqType;
    if (neededPerm == 0) {
        // Shared + false → GlobalReadShared
        reqType = OuterReqType::GlobalReadShared;
    } else {
        // Unique + false/true → GlobalReadUnique
        reqType = OuterReqType::GlobalReadUnique;
    }

    // v4: Check for existing requester entry (retry after BUSY/recall).
    // If found, reuse epoch/reqId so that Clear matches GRANT_HANDSHAKE.
    auto existing = _requesterLines.find(line_pa);

    // ---- Async grant/clear: pending-Clear fast path ----
    // If we already obtained the outer grant and only Clear remains, do NOT
    // retry the whole miss. Re-issuing a
    // fresh ReadReq here would (a) allocate a brand-new reqId (handleGrant has
    // already moved the line out of R_WAIT_GRANT, so isRetry would be false) and
    // (b) make the already-cached ClearResp{original reqId} unmatchable — an
    // infinite retry loop that ends in a Sequencer deadlock. Instead re-drive
    // sendClear() with the ORIGINAL reqId/epoch saved in the pending grant txn,
    // and complete the transaction once the ClearResp is accepted.
    {
        auto pgt = _pendingGrantTxns.find(homePa);
        if (pgt == _pendingGrantTxns.end()) {
            for (auto it = _pendingGrantTxns.begin();
                 it != _pendingGrantTxns.end(); ++it) {
                if (it->second.valid && it->second.localLinePa == line_pa &&
                    it->second.sourceAdapter == adapterIdx) {
                    inform("[PENDING-GRANT-KEY-DRIFT] node=%d localPa=0x%lx "
                           "computedHomePa=0x%lx storedHomePa=0x%lx reqId=%lu\n",
                           _nodeId, line_pa, homePa, it->first,
                           it->second.reqId);
                    pgt = it;
                    homePa = it->first;
                    break;
                }
            }
        }
        if (pgt != _pendingGrantTxns.end() && pgt->second.valid) {
            const PendingGrantTxn txn = pgt->second;
            const bool sameSource = txn.sourceAdapter == adapterIdx;
            if (_losslessOneWayClearEnabled && txn.clearQueued)
                return -2;
            int clearRet = sendClear(homePa, txn.homeNode,
                                     txn.baseEpoch, txn.reqId,
                                     txn.sourceAdapter);
            if (clearRet == -2)
                return -2;   // ClearResp not here yet; keep waiting (same reqId)
            if (clearRet <= 0)
                return -1;   // send/reject is retryable; retain txn and guard
            // Clear accepted: sendClear() has consumed the txn. Finish up.
            OuterGrantType g = txn.grantType;
            const Tick start = txn.outerStartTick;
            const uint64_t completedReqId = txn.reqId;
            DPRINTF(RubyEP,
                    "[PENDING-GRANT-ERASE] node=%d localPa=0x%lx homePa=0x%lx "
                    "sourceSocket=%d reqId=%lu reason=clear_accepted\n",
                    _nodeId, txn.localLinePa, pgt->first, txn.sourceAdapter,
                    completedReqId);
            _pendingGrantTxns.erase(pgt);
            if (start) {
                inform(
                    "[EP-PERF] kind=outer node=%d pa=0x%lx reqId=%lu "
                    "op=%s write_intent=%d grant=%s source_socket=%d "
                    "start=%lu end=%lu latency_ps=%lu\n",
                    _nodeId, homePa, completedReqId,
                    outerOpName(txn.reqType, txn.writeIntent),
                    txn.writeIntent ? 1 : 0, outerGrantName(txn.grantType),
                    txn.sourceAdapter, start, curTick(), curTick() - start);
            }
            if (_epRnfCtrl) {
                _epRnfCtrl->setOuterTxnPending(line_pa, false);
                _epRnfCtrl->signalOuterTxnComplete(line_pa);
            }
            // Only the original socket may consume this grant. A sibling
            // socket may help complete Clear but must retry its own CHI miss.
            return sameSource ? static_cast<int>(g) : -1;
        }
    }

    // Same-node duplicate ReadShared coalescing (remote homes only).
    // another local CPU may miss on the same remote line after a sibling CPU
    // already obtained R_S/R_E/R_M.  Issuing a brand-new outer request here
    // clobbers the stable requester-line state back to R_WAIT_GRANT and can
    // enqueue a pointless duplicate behind a foreign requester, which is what
    // drives the TC6/TC11 dup_retry stall.  Instead, report BUSY and let HN-F
    // retry once the earlier fill becomes visible in the local hierarchy.
    //
    // F12: Only coalesce for REMOTE homes (homeNode != _nodeId).
    // Local-home DSM reads must always go through UBCC for directory tracking.
    if (neededPerm == 0 && existing != _requesterLines.end() &&
        homeNode != _nodeId) {
        RequesterLineState st = existing->second.state;
        if (st == RequesterLineState::R_S ||
            st == RequesterLineState::R_E ||
            st == RequesterLineState::R_M) {
            DPRINTF(RubyEP,
                    "EPBackend node_id=%d: duplicate shared miss PA=0x%lx "
                    "while requester state=%d already covers it — retry local\n",
                    _nodeId, line_pa, static_cast<int>(st));
            return -1;
        }
    }

    // §5.2 Silent Upgrade (Write Hit): when the local requester already holds
    // R_E (clean exclusive) or R_M (dirty modified), guaranteed sole owner by
    // directory one-hot invariant, the write can complete locally with zero
    // cross-node messages — no OuterUpgradeReq, no epoch increment on the home.
    // This is the cross-node analogue of MESI's E→M (or M→M) silent upgrade.
    if (neededPerm == 1 && existing != _requesterLines.end() &&
        homeNode != _nodeId) {
        RequesterLineState st = existing->second.state;
        if (st == RequesterLineState::R_E ||
            st == RequesterLineState::R_M) {
            bool silent = params().silent_upgrade;
            if (silent) {
                // R_E → R_M (or R_M stays R_M): no outer request needed
                existing->second.state = RequesterLineState::R_M;
                if (_verboseLog) {
                DPRINTF(RubyEP, "[UPGRADE-DIAG] node=%d SILENT-WRITE-HIT PA=0x%lx "
                       "(state=%d→R_M, zero cross-node messages)\n",
                        _nodeId, line_pa, static_cast<int>(st));
                }
                inform(
                    "[EP-PERF] kind=upgrade_silent node=%d pa=0x%lx "
                    "start=%lu end=%lu latency_ps=0\n",
                    _nodeId, line_pa, curTick(), curTick());
                outHomeNode = homeNode;
                return static_cast<int>(OuterGrantType::GlobalGrantModified);
            }
        }
    }

    bool isRetry = (existing != _requesterLines.end() &&
                    existing->second.state == RequesterLineState::R_WAIT_GRANT);

    uint64_t reqIdVal;
    RequesterLineEntry entry;
    if (pendingRead != _pendingReadTxns.end()) {
        const PendingReadTxn &txn = pendingRead->second;
        reqIdVal = txn.reqId;
        entry.lineAddr = txn.localLinePa;
        entry.state = RequesterLineState::R_WAIT_GRANT;
        entry.pendingReq = reqType;
        entry.epoch = txn.epoch;
        entry.reqId = txn.reqId;
        entry.writeIntent = txn.writeIntent;
        entry.homeNode = txn.homeNode;
        entry.outerStartTick = txn.outerStartTick;
        isRetry = true;
    } else if (isRetry) {
        reqIdVal = existing->second.reqId;
        // A retry belongs to the already-issued outer transaction. Preserve its
        // first issue tick so capacity waits and transport retries remain part
        // of the reported end-to-end protocol latency.
        entry = existing->second;
        entry.pendingReq = reqType;
        entry.writeIntent = writeIntent;
        entry.homeNode = homeNode;
    } else {
        _epochCounter++;
        reqIdVal = makeRequesterReqId(_nodeId, _epochCounter);
        entry.lineAddr = line_pa;
        entry.state = RequesterLineState::R_WAIT_GRANT;
        entry.pendingReq = reqType;
        entry.epoch = _epochCounter;
        entry.reqId = reqIdVal;    // v4: store reqId
        entry.writeIntent = writeIntent;
        entry.homeNode = homeNode;
    }
    if (!isRetry)
        entry.outerStartTick = curTick();
    _requesterLines[line_pa] = entry;

    if (pendingRead == _pendingReadTxns.end()) {
        PendingReadTxn txn;
        txn.order = order;
        txn.homePa = homePa;
        txn.localLinePa = line_pa;
        txn.homeNode = homeNode;
        txn.homeSocket = homeSocket;
        txn.sourceAdapter = adapterIdx;
        txn.epoch = entry.epoch;
        txn.reqId = reqIdVal;
        txn.neededPerm = neededPerm;
        txn.writeIntent = writeIntent;
        txn.outerStartTick = entry.outerStartTick;
        _pendingReadTxns.emplace(homePa, txn);
        DPRINTF(RubyEP,
                "[PENDING-READ-SAVE] node=%d localPa=0x%lx homePa=0x%lx "
                "sourceSocket=%d epoch=%lu reqId=%lu perm=%d write=%d\n",
                _nodeId, line_pa, homePa, adapterIdx, entry.epoch, reqIdVal,
                neededPerm, writeIntent ? 1 : 0);
    }

    if (!adapter) {
        fatal("EPBackend node_id=%d: UBAdapter required for remote miss "
              "PA=0x%lx homeNode=%d\n",
              _nodeId, line_pa, homeNode);
    }

    // ---- M5 Phase 2: Outer Message Envelope ----
    // Build a proper outer request envelope for dispatch, logging,
    // and future network migration.
    OuterReqEnvelope reqEnv;
    reqEnv.linePa = homePa;
    reqEnv.reqType = reqType;
    reqEnv.writeIntent = writeIntent;
    reqEnv.srcNode = _nodeId;
    reqEnv.epoch = entry.epoch;
    reqEnv.reqId = reqIdVal;  // v4: requester-allocated reqId
    _lastReqEnv = reqEnv;

    DPRINTF(RubyCHIGeneric,
            "EPBackend node_id=%d: outer request envelope "
            "linePa=0x%lx reqType=%d writeIntent=%d srcNode=%d epoch=%lu reqId=%lu\n",
            _nodeId, reqEnv.linePa, static_cast<int>(reqEnv.reqType),
            reqEnv.writeIntent, reqEnv.srcNode, reqEnv.epoch, reqEnv.reqId);

    // Convert outer request type to UBCC's internal enum
    OuterReqType ubccReq =
        (reqType == OuterReqType::GlobalReadShared)
            ? OuterReqType::GlobalReadShared
            : OuterReqType::GlobalReadUnique;

    // ---- M6: Mark outer txn pending before dispatching ----
    // Inform local EP_RNF that an outer transaction is in flight
    // for this line, so HN snoop responses are delayed until completion.
    if (_epRnfCtrl) {
        _epRnfCtrl->setOuterTxnPending(line_pa, true);
    }

    // Send to home UBCC using home PA view and requesterNode
    // M5 Phase 2: capture grant/sentinel visible ticks for envelope
    Tick grantVisibleTick = 0;
    Tick sentinelVisibleTick = 0;
    // ---- M6: Recall detection ----
    bool recallNeeded = false;
    int recallOwnerNode = -1;
    GrantDataSource dataSource = GrantDataSource::HomeMemory;
    uint64_t authEpoch = 0;
    uint64_t grantEpoch = 0;

    OuterGrantType grantTypeVar;
    int pendingInvCount = -1;
    uint64_t pendingInvMask = 0;
    uint64_t committedEpoch = 0;
    DataBlock routedGrantData(64);
    bool routedGrantDataValid = false;
    int grantInt = adapter->sendReadReq(
        homePa, static_cast<int>(ubccReq), writeIntent, _nodeId,
        entry.epoch, reqIdVal, homeNode, ingressSocket, homeSocket,
        &grantVisibleTick, &sentinelVisibleTick,
        &recallNeeded, &recallOwnerNode,
        &dataSource, &authEpoch, &grantEpoch,
        &pendingInvCount, &pendingInvMask, &committedEpoch,
        &routedGrantData, &routedGrantDataValid,
        _pendingReadTxns.at(homePa).order);

    // Port async path: -2 means response pending, callers will retry
    if (grantInt == -2) return -2;

    grantTypeVar = static_cast<OuterGrantType>(grantInt);

    DPRINTF(RubyEP, "[DEBUG-TC5-CLEAR-TRACE] handleRemoteMiss node=%d localPA=0x%lx homePA=0x%lx "
            "grantTypeVar=%d reqId=%lu entryEpoch=%lu authEpoch=%lu recallNeeded=%d owner=%d\n",
            _nodeId, line_pa, homePa, static_cast<int>(grantTypeVar), reqIdVal,
            entry.epoch, authEpoch, recallNeeded, recallOwnerNode);
    DPRINTF(RubyEP, "[DEBUG-RECALL-OUTPUT] EPBackend n=%d PA=0x%lx recallNeeded=%d recallOwnerNode=%d\n",
            _nodeId, line_pa, recallNeeded, recallOwnerNode);

    // ---- M6: Handle recall path ----
    // If the home UBCC signals that a recall is needed, we must
    // route the recall through the owner node's EPBackend
    // (not bypass it with a direct processRecallResponse call).
    if (recallNeeded && recallOwnerNode >= 0) {
        DPRINTF(RubyEP, "[DEBUG-RECALL-ROUTE] EPBackend node=%d PA=0x%lx ownerNode=%d\n",
                _nodeId, line_pa, recallOwnerNode);
        DPRINTF(RubyEP,
                "EPBackend node_id=%d: M6 recall needed PA=0x%lx "
                "ownerNode=%d requesterNode=%d\n",
                _nodeId, line_pa, recallOwnerNode, _nodeId);

        // Build recall message
        OuterRecallMsg recallMsg;
        recallMsg.linePa = homePa;
        recallMsg.ownerLocalPa = _addrMap.buildDsmPA(
            recallOwnerNode, homeNode, offset, homeSocket);
        recallMsg.ownerNode = recallOwnerNode;
        recallMsg.homeNode = homeNode;
        recallMsg.epoch = committedEpoch;
        recallMsg.reqId = reqIdVal;  // v4: outer transaction reqId
        recallMsg.isReadRequest = (reqType == OuterReqType::GlobalReadShared);
        recallMsg.dataNeeded = true;

        _lastRecallMsg = recallMsg;

        DPRINTF(RubyEP,
                "EPBackend node_id=%d: routing recall to owner "
                "EPBackend node %d via UBAdapter\n",
                _nodeId, recallOwnerNode);
        getUBAdapter(0)->sendRecallReqToOwner(recallOwnerNode, recallMsg, homeSocket);
    }

    // ---- M8: Invalidation now owned by Home UBCC (direct fanout) ----
    // Requester no longer routes invalidations; home UBCC sends them
    // directly via its outbound sender interface (ubio_main injects).
    if (pendingInvCount > 0) {
        DPRINTF(RubyEP,
                "EPBackend node_id=%d: home UBCC owns invalidation fanout "
                "PA=0x%lx pendingInvCount=%d mask=0x%lx\n",
                _nodeId, line_pa, pendingInvCount, pendingInvMask);
    }

    // ---- M5 Phase 2: Outer Grant Envelope ----
    // Capture grant decision into structured envelope
    OuterGrantEnvelope grantEnv;
    grantEnv.linePa = homePa;
    grantEnv.homeNode = homeNode;

    // upgrade_invalidate_fix D5: use home's GRANT_HANDSHAKE baseEpoch
    // for the Clear tuple, NOT the requester's local entry.epoch.
    // The home may have rebased the epoch for queued/replayed requests.
    uint64_t grantBaseEpoch = authEpoch;
    if (grantBaseEpoch == 0) {
        grantBaseEpoch = entry.epoch;
    }
    grantEnv.epoch = grantBaseEpoch;
    grantEnv.reqId = reqIdVal;  // v4: outer transaction reqId
    grantEnv.grantVisibleTick = grantVisibleTick;
    grantEnv.sentinelVisibleTick = sentinelVisibleTick;

    // Clear identifies the pending transaction with the base epoch, while the
    // granted cache line must carry the epoch Home commits on that Clear.
    uint64_t ownerEpoch = grantEpoch ? grantEpoch : grantBaseEpoch;
    entry.epoch = ownerEpoch;
    _requesterLines[line_pa] = entry;

    // Self-test assertion: sentinelVisibleTick <= grantVisibleTick
    if (sentinelVisibleTick > grantVisibleTick) {
        fatal("EPBackend node_id=%d: tick ordering violation "
              "PA=0x%lx sentinelVisibleTick=%lu > grantVisibleTick=%lu\n",
              _nodeId, line_pa, sentinelVisibleTick, grantVisibleTick);
    }

    // Q3: Busy — caller should retry later.
    // This request never obtained a grant, so the temporary M6 busy window
    // must be torn down here; otherwise EP-RNF keeps the line marked as
    // outerTxnPending forever and later retries / delayed snoop responses
    // can self-deadlock.
    if (static_cast<int>(grantTypeVar) < 0) {
        if (_epRnfCtrl) {
            _epRnfCtrl->setOuterTxnPending(line_pa, false);
            _epRnfCtrl->signalOuterTxnComplete(line_pa);
        }
        return -1;
    }

    // Convert UBCC grant back to EPBackend's OuterGrantType
    OuterGrantType grant;
    switch (grantTypeVar) {
        case OuterGrantType::GlobalGrantShared:
            grant = OuterGrantType::GlobalGrantShared;
            grantEnv.grantType = OuterGrantType::GlobalGrantShared;
            break;
        case OuterGrantType::GlobalGrantExclusive:
            grant = OuterGrantType::GlobalGrantExclusive;
            grantEnv.grantType = OuterGrantType::GlobalGrantExclusive;
            break;
        case OuterGrantType::GlobalGrantModified:
            grant = OuterGrantType::GlobalGrantModified;
            grantEnv.grantType = OuterGrantType::GlobalGrantModified;
            break;
        default:
            fatal("EPBackend node_id=%d: unknown UBCC grant %d\n",
                  _nodeId, static_cast<int>(grantTypeVar));
    }

    _lastGrantEnv = grantEnv;

    // upgrade_invalidate_fix D5: save PendingGrantTxn for Clear tuple correctness
    {
        PendingGrantTxn txn;
        txn.valid = true;
        txn.linePa = homePa;
        txn.localLinePa = line_pa;
        txn.homeNode = homeNode;
        txn.baseEpoch = grantBaseEpoch;
        txn.reqId = reqIdVal;
        txn.sourceAdapter = adapterIdx;
        txn.reqType = entry.pendingReq;
        txn.writeIntent = entry.writeIntent;
        txn.grantType = grantEnv.grantType;
        txn.outerStartTick = entry.outerStartTick;
        auto existingTxn = _pendingGrantTxns.find(homePa);
        if (existingTxn != _pendingGrantTxns.end() && existingTxn->second.valid &&
            (existingTxn->second.reqId != txn.reqId ||
             existingTxn->second.sourceAdapter != txn.sourceAdapter ||
             existingTxn->second.localLinePa != txn.localLinePa ||
             existingTxn->second.baseEpoch != txn.baseEpoch)) {
            inform("[PENDING-GRANT-OVERWRITE-BLOCKED] node=%d homePa=0x%lx "
                   "oldLocalPa=0x%lx newLocalPa=0x%lx oldSocket=%d newSocket=%d "
                   "oldEpoch=%lu newEpoch=%lu oldReqId=%lu newReqId=%lu\n",
                   _nodeId, homePa, existingTxn->second.localLinePa,
                   txn.localLinePa, existingTxn->second.sourceAdapter,
                   txn.sourceAdapter, existingTxn->second.baseEpoch,
                   txn.baseEpoch, existingTxn->second.reqId, txn.reqId);
            return -2;
        }
        _pendingGrantTxns[homePa] = txn;
        _pendingReadTxns.erase(homePa);
        DPRINTF(RubyEP,
                "[PENDING-GRANT-SAVE] node=%d localPa=0x%lx homePa=0x%lx "
                "sourceSocket=%d baseEpoch=%lu reqId=%lu grantType=%d\n",
                _nodeId, line_pa, homePa, txn.sourceAdapter, txn.baseEpoch,
                txn.reqId, static_cast<int>(txn.grantType));
    }

    DPRINTF(RubyCHIGeneric,
            "EPBackend node_id=%d: outer grant envelope "
            "linePa=0x%lx grantType=%d homeNode=%d epoch=%lu reqId=%lu\n",
            _nodeId, grantEnv.linePa, static_cast<int>(grantEnv.grantType),
            grantEnv.homeNode, grantEnv.epoch, grantEnv.reqId);

    // Handle grant result and update bookkeeping
    OuterGrantType result = handleGrant(line_pa, grant, homeNode);

    // Non-transaction-owned reads require an explicit wire payload. Recall
    // transactions may still use their transaction-owned captured payload.
    // Phase C1: route push/ReadResp grant data directly to _lastGrantDataBlock.
    // Do NOT use _recallCaptureData* — it is a controller-global slot shared
    // across all PAs and can be cleared by a concurrent unrelated Recall.
    if (routedGrantDataValid) {
        _lastGrantDataBlock = routedGrantData;
        _lastGrantDataValid = true;
        _lastGrantDataSource = GrantDataSource::RecallBuffer;
        PendingGrantData &pendingData = _pendingGrantData[line_pa];
        pendingData.data = routedGrantData;
        pendingData.source = GrantDataSource::RecallBuffer;
        pendingData.valid = true;
        DPRINTF(RubyEP,
                     "[C1-GRANT-DATA-DIRECT] node=%d pa=0x%lx "
                     "grant data routed directly (bypass recall capture)\n",
                     _nodeId, homePa);
        // ── Phase C4 trace point 7: EPBackend routed grant word ──
        {
            uint64_t off = homePa & 0x1FFFULL;
            uint64_t ckOff = homePa & 0xFFFFFULL;
            if (ckOff < 0x80000ULL && (off % 64 == 0)) {
                uint64_t w0 = 0;
                for (int i = 0; i < 8; i++)
                    ((uint8_t*)&w0)[i] = _lastGrantDataBlock.getByte(i);
                DPRINTF(RubyEP,
                    "[C4-EPB-DIRECT] node=%d pa=0x%lx off=0x%lx w0=0x%016lx\n",
                    _nodeId, homePa, off, w0);
            }
        }
    } else if (dataSource == GrantDataSource::RecallBuffer &&
               _recallCaptureDataValid) {
        populateGrantData(homePa, GrantDataSource::RecallBuffer);
        PendingGrantData &pendingData = _pendingGrantData[line_pa];
        pendingData.data = _lastGrantDataBlock;
        pendingData.source = GrantDataSource::RecallBuffer;
        pendingData.valid = _lastGrantDataValid;
    } else {
        fatal("EPBackend node_id=%d: successful Home read lacks wire data "
              "localPA=0x%lx homePA=0x%lx source=%d\n", _nodeId, line_pa,
              homePa, static_cast<int>(dataSource));
    }

    // Experimental lossless one-way profile: the grant may now flow into the
    // local CHI hierarchy, but Clear is deliberately NOT sent here. The real
    // publication point is the existing HA SLICC Final action in Sequencer,
    // after cache/data and directory publication and just before TBE retirement.
    // Home retains WAITING_CLEAR in the meantime, so same-line conflicts remain
    // blocked.
    if (_losslessOneWayClearEnabled) {
        inform("[CLEAR-ONEWAY] phase=grant_received node=%d localPa=0x%lx "
               "homePa=0x%lx reqId=%lu tick=%lu\n", _nodeId, line_pa,
               homePa, grantEnv.reqId, curTick());
        return static_cast<int>(result);
    }

    int clearRet = sendClear(homePa, homeNode, grantEnv.epoch, grantEnv.reqId,
                              adapterIdx);
    // TEST-ONLY op=8: let this relaxed read install its REAL returned data while
    // its REAL Clear responsibility remains live. This exposes the predecessor
    // to fence BEGIN without an O3 load->Clear->BEGIN cycle. Never enabled for
    // production, acquire reads, or without the explicitly armed control page.
    if (clearRet == -2 && testOnlyAsyncClear(cc::order::Child{
            cc::order::ChildKind::Grant, uint16_t(homeNode), uint16_t(homeSocket),
            uint16_t(adapterIdx), grantEnv.reqId})) {
        auto &txn = _pendingGrantTxns.at(homePa);
        txn.testOnlyAsync = true;
        txn.asyncOrder = outerChildStamp(cc::order::Child{
            cc::order::ChildKind::Grant, uint16_t(homeNode), uint16_t(homeSocket),
            uint16_t(adapterIdx), grantEnv.reqId});
        return static_cast<int>(result);
    }
    if (clearRet == -2) return -2;
    if (clearRet <= 0)
        return -1;

    // ---- M6: Clear outer txn pending and signal completion (after Clear) ----
    if (_epRnfCtrl) {
        _epRnfCtrl->setOuterTxnPending(line_pa, false);
        _epRnfCtrl->signalOuterTxnComplete(line_pa);
    }

    return static_cast<int>(result);

    fatal("EPBackend node_id=%d: no UBCC available for remote miss "
          "PA=0x%lx\n", _nodeId, line_pa);
    return -1;
}

void
EPBackend::notifyLocalLinePublished(uint64_t localLinePa, int sourceSocket)
{
    if (!_losslessOneWayClearEnabled)
        return;

    const uint64_t offset = _addrMap.dsmOffset(localLinePa);
    int homeNode = _addrMap.homeNode(_nodeId, localLinePa);
    int homeSocket = _addrMap.homeSocket(_nodeId, localLinePa);
    if (homeNode < 0 || homeSocket < 0)
        return;
    const uint64_t homePa = _addrMap.buildDsmPA(
        homeNode, homeNode, offset, homeSocket);
    auto txnIt = _pendingGrantTxns.find(homePa);
    if (txnIt == _pendingGrantTxns.end() || !txnIt->second.valid ||
        txnIt->second.sourceAdapter != sourceSocket)
        return;
    if (txnIt->second.clearQueued)
        return;

    PendingGrantTxn txn = txnIt->second;
    txnIt->second.clearQueued = true;
    fatal_if(txn.sourceAdapter != sourceSocket,
             "EPBackend node_id=%d: publication socket mismatch PA=0x%lx "
             "grantSocket=%d ackSocket=%d", _nodeId, localLinePa,
             txn.sourceAdapter, sourceSocket);
    UBAdapter *adapter = getUBAdapter(txn.sourceAdapter);
    fatal_if(!adapter,
             "EPBackend node_id=%d: no adapter for one-way Clear socket=%d",
             _nodeId, txn.sourceAdapter);

    inform("[CLEAR-ONEWAY] phase=local_publication node=%d sourceSocket=%d "
           "homeNode=%d homeSocket=%d localPa=0x%lx homePa=0x%lx "
           "reqId=%lu tick=%lu\n", _nodeId, txn.sourceAdapter, txn.homeNode,
           homeSocket, localLinePa, homePa, txn.reqId, curTick());
    fatal_if(!adapter->sendClearReqOneWay(
                 homePa, _nodeId, txn.baseEpoch, txn.reqId, txn.homeNode,
                 homeSocket),
             "EPBackend node_id=%d: failed to queue lossless one-way Clear "
             "PA=0x%lx reqId=%lu", _nodeId, homePa, txn.reqId);

    OuterClearMsg clearMsg;
    clearMsg.linePa = homePa;
    clearMsg.srcNode = _nodeId;
    clearMsg.homeNode = txn.homeNode;
    clearMsg.epoch = txn.baseEpoch;
    clearMsg.reqId = txn.reqId;
    clearMsg.reason = ClearReason::GrantHandshake;
    _lastClearMsg = clearMsg;
    inform("[CLEAR-ONEWAY] phase=clear_queued node=%d sourceSocket=%d "
           "homeNode=%d homeSocket=%d localPa=0x%lx homePa=0x%lx "
           "reqId=%lu tick=%lu\n", _nodeId, txn.sourceAdapter, txn.homeNode,
           homeSocket, localLinePa, homePa, txn.reqId, curTick());
}

void
EPBackend::notifyOneWayClearHandedOff(
    uint64_t homePa, int sourceSocket, uint64_t reqId)
{
    auto txnIt = _pendingGrantTxns.find(homePa);
    if (txnIt == _pendingGrantTxns.end() || !txnIt->second.valid ||
        !txnIt->second.clearQueued ||
        txnIt->second.sourceAdapter != sourceSocket ||
        txnIt->second.reqId != reqId) {
        warn("EPBackend node_id=%d: one-way Clear handoff tuple mismatch "
             "homePa=0x%lx sourceSocket=%d reqId=%lu\n",
             _nodeId, homePa, sourceSocket, reqId);
        return;
    }
    const PendingGrantTxn txn = txnIt->second;
    inform("[PENDING-GRANT-ERASE] node=%d localPa=0x%lx homePa=0x%lx "
           "sourceSocket=%d reqId=%lu reason=oneway_transport_handoff\n",
           _nodeId, txn.localLinePa, homePa, sourceSocket, reqId);
    _pendingGrantTxns.erase(txnIt);
    inform("[CLEAR-ONEWAY] phase=transport_handoff node=%d sourceSocket=%d "
           "homeNode=%d homePa=0x%lx reqId=%lu tick=%lu\n",
           _nodeId, sourceSocket, txn.homeNode, homePa, reqId, curTick());
    if (txn.outerStartTick) {
        inform("[EP-PERF] kind=outer_oneway_root node=%d pa=0x%lx reqId=%lu "
               "op=%s write_intent=%d grant=%s source_socket=%d "
               "start=%lu end=%lu latency_ps=%lu\n", _nodeId, homePa,
               reqId, outerOpName(txn.reqType, txn.writeIntent),
               txn.writeIntent ? 1 : 0, outerGrantName(txn.grantType),
               txn.sourceAdapter, txn.outerStartTick, curTick(),
               curTick() - txn.outerStartTick);
    }
    if (_epRnfCtrl) {
        _epRnfCtrl->setOuterTxnPending(txn.localLinePa, false);
        _epRnfCtrl->signalOuterTxnComplete(txn.localLinePa);
    }
}

int
EPBackend::handleRemoteDemandMiss(uint64_t line_pa, int neededPerm,
                                   bool writeIntent, int ingressSocket,
                                   int& outHomeNode, const cc::order::Stamp &order)
{
    // HA mode must enter handleRemoteMiss without mutating legacy requester
    // state; that function branches to HAPermissionReq before all legacy work.
    if (!_haEndpointEnabled) {
        int homeNode = homeNodeCrossNode(line_pa);
        int homeSocket = _addrMap.homeSocket(_nodeId, line_pa);
        if (homeSocket < 0)
            homeSocket = 0;
        const uint64_t offset = _addrMap.dsmOffset(line_pa);
        const uint64_t homePa = _addrMap.buildDsmPA(
            homeNode, homeNode, offset, homeSocket);
        bool pendingClear = false;
        auto pending = _pendingGrantTxns.find(homePa);
        pendingClear = pending != _pendingGrantTxns.end() &&
            pending->second.valid;
        auto existing = _requesterLines.find(line_pa);
        if (existing != _requesterLines.end() &&
            existing->second.state != RequesterLineState::R_WAIT_GRANT &&
            !pendingClear) {
            DPRINTF(RubyEP,
                    "EPBackend node_id=%d: HN-F confirmed local miss PA=0x%lx "
                    "invalidating stale requester state=%d\n",
                    _nodeId, line_pa, static_cast<int>(existing->second.state));
            existing->second.state = RequesterLineState::R_I;
        }
    }
    return handleRemoteMiss(line_pa, neededPerm, writeIntent,
                            ingressSocket, outHomeNode, order);
}

void
EPBackend::completeHARemoteGrant(uint64_t linePa, int neededPerm,
                                 bool writeIntent, int ingressSocket)
{
    if (!_haEndpointEnabled)
        return;

    const int sourceSocket =
        (ingressSocket >= 0 && ingressSocket < _numSockets) ? ingressSocket : 0;
    const HARemoteMissKey key{linePa, sourceSocket, neededPerm, writeIntent};
    auto it = _haRemoteMisses.find(key);
    fatal_if(it == _haRemoteMisses.end() || !it->second.awaitingInstall ||
                 it->second.reqId == 0,
             "EPBackend node_id=%d: invalid HA remote-grant completion "
             "PA=0x%lx perm=%d writeIntent=%d socket=%d", _nodeId, linePa,
             neededPerm, writeIntent, sourceSocket);

    const HARemoteMissContext &ctx = it->second;
    recordHAInstall(linePa, HAOperation::Read, ctx.permissionEpoch,
                    ctx.homeNode, ctx.reqId, ctx.sourceSocket);
    fatal_if(!acknowledgeHAPermission(
                 ctx.homePa, ctx.operation, HAStatus::Ok,
                 ctx.permissionEpoch, ctx.homeNode, ctx.homeSocket, ctx.reqId,
                 ctx.sourceSocket),
             "EPBackend node_id=%d: failed to queue HA permission Ack "
             "PA=0x%lx reqId=%lu", _nodeId, linePa, ctx.reqId);
    _haRemoteMisses.erase(it);
}

OuterGrantType
EPBackend::handleGrant(uint64_t line_pa, OuterGrantType grant, int homeNode)
{
    DPRINTF(RubyCHIGeneric,
            "EPBackend node_id=%d: handleGrant PA=0x%lx grant=%d homeNode=%d\n",
            _nodeId, line_pa, static_cast<int>(grant), homeNode);

    auto it = _requesterLines.find(line_pa);
    if (it == _requesterLines.end()) {
        fatal("EPBackend node_id=%d: grant for unknown line PA=0x%lx\n",
              _nodeId, line_pa);
    }

    // Update requester bookkeeping based on grant
    switch (grant) {
        case OuterGrantType::GlobalGrantShared:
            it->second.state = RequesterLineState::R_S;
            DPRINTF(RubyCHIGeneric,
                    "EPBackend node_id=%d: line 0x%lx -> R_S\n",
                    _nodeId, line_pa);
            break;
        case OuterGrantType::GlobalGrantExclusive:
            it->second.state = RequesterLineState::R_E;
            if (_verboseLog) {
            DPRINTF(RubyEP, "[RE-DIAG] node=%d line 0x%lx -> R_E (GrantExclusive)\n",
                    _nodeId, line_pa);
            }
            DPRINTF(RubyCHIGeneric,
                    "EPBackend node_id=%d: line 0x%lx -> R_E (GrantExclusive)\n",
                    _nodeId, line_pa);
            break;
        case OuterGrantType::GlobalGrantModified:
            it->second.state = RequesterLineState::R_M;
            DPRINTF(RubyCHIGeneric,
                    "EPBackend node_id=%d: line 0x%lx -> R_M (GrantModified)\n",
                    _nodeId, line_pa);
            break;
        default:
            fatal("EPBackend node_id=%d: unknown grant type %d\n",
                  _nodeId, static_cast<int>(grant));
    }

    // X-fix: clear stale active-recall markers when this requester line is
    // re-acquired (R_S/R_E/R_M). This preserves RECALL-SNOOP protection for
    // the immediate recall-induced SnpCleanInvalid (which arrives before any
    // explicit re-fetch), while preventing old recall markers from poisoning a
    // later genuine local upgrade on the same line (TC42 pattern).
    clearActiveRecall(line_pa);
    if (homeNode >= 0) {
        int homeSocket = _addrMap.homeSocket(_nodeId, line_pa);
        if (homeSocket < 0) homeSocket = 0;
        uint64_t offset = _addrMap.dsmOffset(line_pa);
        uint64_t homePa = _addrMap.buildDsmPA(homeNode, homeNode,
                                              offset, homeSocket);
        if (homePa != line_pa) {
            clearActiveRecall(homePa);
        }
    }

    return grant;
}

// ---- F3: Grant Data Populator (HomeMemory / RecallBuffer / NoData) ----

void
EPBackend::populateGrantData(uint64_t homePa, GrantDataSource dataSource)
{
    static const int lineSize = 64; // cache line size
    DPRINTF(RubyEP, "[DEBUG-F3-DEBUG] populateGrantData node=%d homePA=0x%lx dataSource=%d\n",
            _nodeId, homePa, static_cast<int>(dataSource));

    uint8_t buf[64] = {};
    bool dataPopulated = false;

    switch (dataSource) {
        case GrantDataSource::HomeMemory:
            fatal("EPBackend node_id=%d: HomeMemory grant for PA=0x%lx "
                  "requires an explicit 64-byte wire payload\n", _nodeId,
                  homePa);
            break;

        case GrantDataSource::RecallBuffer: {
            // F3: Copy from recall capture buffer (dirty data from owner eviction).
            // This is consumed exactly once per recall cycle.
            if (_recallCaptureDataValid) {
                _lastGrantDataBlock = _recallCaptureDataBlock;
                _recallCaptureDataValid = false; // consume once
                _lastGrantDataValid = true;
                _lastGrantDataSource = GrantDataSource::RecallBuffer;
                dataPopulated = true;
                DPRINTF(RubyCHIGeneric,
                        "EPBackend node_id=%d: RecallBuffer data used "
                        "for PA=0x%lx\n", _nodeId, homePa);
            } else {
                // F3: Recall buffer data not ready — leave _lastGrantDataValid=false
                // so EPSNFController can detect and defer/retry instead of
                // silently sending zero-filled CompData.
                warn("EPBackend node_id=%d: RecallBuffer data NOT READY "
                     "for PA=0x%lx — grant data deferred\n",
                     _nodeId, homePa);
            }
            break;
        }

        case GrantDataSource::NoData: {
            // F3: Explicit NoData — zero-fill is the correct behavior.
            memset(buf, 0, lineSize);
            _lastGrantDataBlock.setData(buf, 0, lineSize);
            _lastGrantDataValid = true;
            _lastGrantDataSource = GrantDataSource::NoData;
            dataPopulated = true;
            DPRINTF(RubyCHIGeneric,
                    "EPBackend node_id=%d: NoData, zero-filled PA=0x%lx\n",
                    _nodeId, homePa);
            break;
        }
    }

    if (!dataPopulated) {
        _lastGrantDataValid = false;
        _lastGrantDataSource = dataSource;  // preserve intent for caller inspection
    }
}

const uint8_t*
EPBackend::lastGrantData() const
{
    if (!_lastGrantDataValid)
        return nullptr;
    return _lastGrantDataBlock.getData(0, 64);
}

bool
EPBackend::getStoreAuthorization(uint64_t linePa, int sourceSocket,
                                  int &requesterNode,
                                  uint64_t &permissionEpoch) const
{
    requesterNode = _nodeId;
    if (_haEndpointEnabled) {
        auto it = _haRequesterLines.find({sourceSocket, linePa});
        if (it != _haRequesterLines.end()) {
            permissionEpoch = it->second.epoch;
            return true;
        }
        for (const auto &entry : _haRemoteMisses) {
            const HARemoteMissContext &ctx = entry.second;
            if (std::get<0>(entry.first) == linePa &&
                ctx.sourceSocket == sourceSocket && ctx.awaitingInstall) {
                permissionEpoch = ctx.permissionEpoch;
                return true;
            }
        }
        return false;
    }
    auto it = _requesterLines.find(linePa);
    if (it == _requesterLines.end())
        return false;
    permissionEpoch = it->second.epoch;
    return true;
}

int
EPBackend::lastGrantDataSize() const
{
    return _lastGrantDataValid ? 64 : 0;
}

int
EPBackend::takeGrantData(uint64_t linePa, DataBlock &data,
                         GrantDataSource &source)
{
    auto it = _pendingGrantData.find(linePa);
    if (it == _pendingGrantData.end()) {
        return -1;
    }

    source = it->second.source;
    if (it->second.valid)
        data = it->second.data;
    const bool valid = it->second.valid;
    _pendingGrantData.erase(it);
    return valid ? 1 : 0;
}

// ---- M5 Inspection API ----

RequesterLineSnapshot
EPBackend::inspectRequesterState(uint64_t line_pa) const
{
    RequesterLineSnapshot snap;
    snap.valid = false;

    auto it = _requesterLines.find(line_pa);
    if (it != _requesterLines.end()) {
        snap.valid = true;
        snap.lineAddr = it->second.lineAddr;
        snap.state = static_cast<int>(it->second.state);
        snap.pendingReq = static_cast<int>(it->second.pendingReq);
        snap.writeIntent = it->second.writeIntent;
        snap.epoch = it->second.epoch;
        snap.homeNode = it->second.homeNode;
    }

    return snap;
}

void
EPBackend::recordSideband(uint64_t line_pa, int neededPerm, bool writeIntent,
                           int outerReqType, int grantResult, int homeNode)
{
    _lastSideband.valid = true;
    _lastSideband.lineAddr = line_pa;
    _lastSideband.neededPerm = neededPerm;
    _lastSideband.writeIntent = writeIntent;
    _lastSideband.outerReqType = outerReqType;
    _lastSideband.grantResult = grantResult;
    _lastSideband.homeNode = homeNode;
}

SidebandSnapshot
EPBackend::inspectLastSideband() const
{
    return _lastSideband;
}

void
EPBackend::clearSidebandSnapshot()
{
    _lastSideband.valid = false;
    _lastSideband.lineAddr = 0;
    _lastSideband.neededPerm = 0;
    _lastSideband.writeIntent = false;
    _lastSideband.outerReqType = -1;
    _lastSideband.grantResult = -1;
    _lastSideband.homeNode = -1;
}

void
EPBackend::setMetaRnfController(MetaRNFController *ctrl)
{
    _metaRnf = ctrl;
}

// ---- M5 Phase 2: Diagnose Expected Grant ----

std::string
EPBackend::diagnoseExpectedGrant(int neededPerm, bool writeIntent) const
{
    if (neededPerm == 0) {
        // Shared → always GrantShared
        if (writeIntent) {
            return "ILLEGAL: Shared+writeIntent=true is invalid";
        }
        return "Shared";
    } else {
        // Unique
        if (writeIntent) {
            return "Modified";
        } else {
            return "Exclusive";
        }
    }
}

// ---- M6: Recall Management ----

// Phase 0.4: C4 Direct-Forward gate — controlled by SimObject Param direct_fwd.
// Default True enables direct-forward (owner→requester bypass).

bool
EPBackend::handleRecallRequest(const OuterRecallMsg &recallMsg)
{
    if (_verboseLog) {
    DPRINTF(RubyEP, "[RECALL-ENTRY] EPBackend node=%d PA=0x%lx ownerNode=%d homeNode=%d\n",
            _nodeId, recallMsg.linePa, recallMsg.ownerNode, recallMsg.homeNode);
    }
    DPRINTF(RubyEP,
                 "[RECALL-ENTRY-ERR] node=%d PA=0x%lx ownerNode=%d homeNode=%d reqId=%lu isRead=%d dataNeeded=%d curT=%lu\n",
                 _nodeId, recallMsg.linePa, recallMsg.ownerNode,
                 recallMsg.homeNode, recallMsg.reqId,
                 recallMsg.isReadRequest ? 1 : 0,
                 recallMsg.dataNeeded ? 1 : 0, curTick());
    DPRINTF(RubyEP,
            "EPBackend node_id=%d: handleRecallRequest "
            "PA=0x%lx ownerNode=%d homeNode=%d epoch=%lu "
            "isRead=%d dataNeeded=%d\n",
            _nodeId, recallMsg.linePa, recallMsg.ownerNode,
            recallMsg.homeNode, recallMsg.epoch,
            recallMsg.isReadRequest, recallMsg.dataNeeded);

    // M6 P0-3: Validate — this node must be the recall target.
    // A mismatch indicates a routing bug or stale recall message;
    // silently processing is a correctness hazard.
    if (recallMsg.ownerNode != _nodeId) {
        fatal("EPBackend node_id=%d: recall target mismatch "
              "expected=%d got=%d\n",
              _nodeId, recallMsg.ownerNode, _nodeId);
    }

    // Store recall message for inspection
    _lastRecallMsg = recallMsg;
    _recallReceivedCount++;

    if (!_pendingRecalls.emplace(recallMsg.linePa, recallMsg.homeNode,
                                 recallMsg.epoch, recallMsg.reqId,
                                 recallMsg.sourceSocket).second) {
        DPRINTF(RubyEP, "[RECALL-COALESCE] PA=0x%lx reqId=%lu\n",
                recallMsg.linePa, recallMsg.reqId);
        return true;
    }

    const Addr observedPa = recallMsg.ownerLocalPa != 0
        ? recallMsg.ownerLocalPa : recallMsg.linePa;
    traceLLSCControl(recallMsg.isReadRequest ? "recall_shared":"recall_unique",recallMsg.reqId,
        recallMsg.linePa,observedPa,recallMsg.sourceSocket,
        _haEndpointEnabled ? _haNodeResident.count(observedPa) : inspectRequesterState(observedPa).valid);
    if (_haEndpointEnabled && !_haNodeResident.count(observedPa)) {
        // A lease can outlive the last physical copy. HN final I is a coherent
        // negative observation after dirty persistence; never substitute L1
        // absence or zero payload for this proof.
        OuterRecallResponse response;
        response.linePa = recallMsg.linePa;
        response.ownerNode = recallMsg.ownerNode;
        response.homeNode = recallMsg.homeNode;
        response.epoch = recallMsg.epoch;
        response.reqId = recallMsg.reqId;
        response.sourceSocket = recallMsg.sourceSocket;
        response.ackReceived = true;
        response.dataReturned = false;
        sendRecallResponse(response);
        return true;
    }

    // Track active recall for self-snoop detection in EPRNFController.
    // Store both local PA (matches SnpCleanInvalid msg->m_addr) and home PA.
    {
        uint64_t localPA = (recallMsg.ownerLocalPa != 0)
                              ? recallMsg.ownerLocalPa
                              : recallMsg.linePa;
        _activeRecallPAs[localPA] = true;
        _activeRecallPAs[recallMsg.linePa] = true;
        if (_verboseLog) {
        DPRINTF(RubyEP, "[RECALL-DIAG] node=%d active-recall-set linePA=0x%lx localPA=0x%lx\n",
                _nodeId, recallMsg.linePa, localPA);
        }
    }

    // Preserve dirty custody BEFORE revoking access. EPSNF may receive an
    // already-issued replacement only after this recall has changed R_M to I/S.
    // The payload stays in native CHI/EPSNF storage, never in this descriptor.
    if (!_haEndpointEnabled) {
        const auto permission = inspectRequesterState(observedPa);
        if (permission.valid && permission.state ==
                static_cast<int>(RequesterLineState::R_M)) {
            fatal_if(permission.epoch != recallMsg.epoch ||
                         _recallCustody.count(observedPa),
                     "Recall dirty custody incarnation mismatch PA=%#lx",
                     observedPa);
            RecallCustody custody;
            custody.permission = permission;
            custody.reqId = recallMsg.reqId;
            _recallCustody.emplace(observedPa, custody);
        }
    }

    // ---- M7: Update requester-side bookkeeping ----
    // Recall result split:
    //   - Read recall → old owner downgrades to shared (R_S)
    //   - Unique/write recall → old owner invalidates (R_I)
    // P1-4: Use ownerLocalPa (owner's local PA) for _requesterLines lookup.
    // linePa is the home-node PA view and may not match the owner's local PA.
    {
        uint64_t lookupPa = (recallMsg.ownerLocalPa != 0)
                               ? recallMsg.ownerLocalPa
                               : recallMsg.linePa;
        auto it = _requesterLines.find(lookupPa);
        if (it != _requesterLines.end()) {
            if (recallMsg.isReadRequest) {
                // Downgrade to shared
                it->second.state = RequesterLineState::R_S;
            } else {
                // Invalidate
                it->second.state = RequesterLineState::R_I;
            }
        }
    }

    // ---- F2: Real CHI recall via EP-RNF → HN-F → L2 ----
    // Replaces the functionalRead + phys_mem broadcast + fake sendRecallResponse
    // path with a proper async CHI request.  The callback sends the recall
    // response carrying actual data captured from the cache hierarchy.
    uint64_t ownerLocalPa = (recallMsg.ownerLocalPa != 0)
                               ? recallMsg.ownerLocalPa
                               : recallMsg.linePa;

    if (!_epRnfCtrl) {
        fatal("EPBackend node_id=%d: no EP_RNF controller for recall "
              "PA=0x%lx\n", _nodeId, recallMsg.linePa);
    }

    // Capture recallMsg fields for the async callback
    OuterRecallMsg capturedMsg = recallMsg;
    if (recallMsg.isReadRequest) {
        // HA's private L1 can retain a local line after the HN lost its proxy
        // directory entry. A real owner-downgrade control still clears that
        // line's exclusive monitor, before returning the recall response.
        // A dependent base-read probe is part of the local SC's own unique
        // acquisition, not an intervening write. Real upstream snoops still
        // invalidate their targets' monitors through the CHI controller.
        if(_haEndpointEnabled && !haBaseReadPending(ownerLocalPa)) for(auto *seq:_atomicSequencers)
            seq->seInvalidateReservation(ownerLocalPa);
        // Read recall: ReadShared to downgrade owner to R_S
        if (_verboseLog) {
        DPRINTF(RubyEP, "[RECALL-DIAG] node=%d initiating ReadShared recall PA=0x%lx\n",
                _nodeId, recallMsg.linePa);
        }
        DPRINTF(RubyEP,
                     "[RECALL-START-ERR] node=%d kind=ReadShared linePA=0x%lx localPA=0x%lx reqId=%lu curT=%lu\n",
                     _nodeId, recallMsg.linePa, ownerLocalPa,
                     recallMsg.reqId, curTick());
        // R2: Clear stale recall capture data before initiating new recall
        setRecallCaptureData(DataBlock(64), false);
        _epRnfCtrl->startReadShared(ownerLocalPa,
            [this, capturedMsg, ownerLocalPa](bool success, const DataBlock &capturedData,
                                bool capturedDataValid) {
                if (_verboseLog) {
                DPRINTF(RubyEP, "[RECALL-DIAG] node=%d ReadShared callback success=%d valid=%d\n",
                        _nodeId, success, capturedDataValid);
                }
                DPRINTF(RubyEP,
                             "[RECALL-CB-ERR] node=%d kind=ReadShared linePA=0x%lx reqId=%lu success=%d valid=%d curT=%lu\n",
                             _nodeId, capturedMsg.linePa, capturedMsg.reqId,
                             success ? 1 : 0,
                              capturedDataValid ? 1 : 0, curTick());
                OuterRecallResponse resp;
                resp.linePa = capturedMsg.linePa;
                resp.ownerNode = capturedMsg.ownerNode;
                resp.homeNode = capturedMsg.homeNode;
                resp.epoch = capturedMsg.epoch;
                resp.reqId = capturedMsg.reqId;
                resp.sourceSocket = capturedMsg.sourceSocket;
                // A data-bearing recall is successful only when the CHI
                // transaction itself delivered every byte of the line.
                resp.ackReceived = success;
                resp.dataReturned = capturedMsg.dataNeeded &&
                    resp.ackReceived && capturedDataValid;
                if (resp.dataReturned) {
                    if (capturedDataValid && !resp.hasDataPayload)
                        resp.dataPayload = capturedData;
                    resp.hasDataPayload = true;
                }
                // C4: Direct-forward data to requester (requester ≠ owner ≠ home)
                {
                    bool canForward = params().direct_fwd &&
                                      (capturedMsg.requesterNode >= 0 &&
                                       capturedMsg.requesterNode != capturedMsg.ownerNode &&
                                       capturedMsg.requesterNode != capturedMsg.homeNode);
                    if (canForward && resp.dataReturned && capturedMsg.requesterNode >= 0) {
                        if (getUBAdapter(0)) {
                            CoherenceMessage directData;
                            directData.h.type = CoherenceMessageType::ReadResp;
                            directData.h.srcNode = _nodeId;
                            directData.h.srcSocket = 0;
                            directData.h.dstNode = capturedMsg.requesterNode;
                            directData.h.dstSocket = capturedMsg.requesterSocket;
                            directData.h.homeNode = capturedMsg.homeNode;
                            directData.h.homeSocket = 0;
                            directData.h.homeLinePa = capturedMsg.linePa;
                            directData.h.epoch = capturedMsg.epoch;
                            // C4: reqId=0 so this ReadResp is NOT consumed
                            // by the requester's synchronous sendReadReq poll.
                            // The push-grant from home carries the full metadata.
                            directData.h.reqId = 0;
                            directData.h.flags = static_cast<uint32_t>(CFLAG_DATA_FORWARDED)
                                               | static_cast<uint32_t>(CFLAG_HAS_DATA)
                                               | static_cast<uint32_t>(CFLAG_DATA_RETURNED);
                            memcpy(directData.b.readResp.grantData,
                                   resp.dataPayload.getData(0, 64), 64);
                            getUBAdapter(0)->sendDirectData(directData);
                            resp.dataForwarded = true;
                            resp.dataForwardedTo = capturedMsg.requesterNode;
                            if (_verboseLog) {
                            DPRINTF(RubyEP, "[C4-FORWARD] RS node=%d forward data to requester=%d PA=0x%lx\n",
                                    _nodeId, capturedMsg.requesterNode, capturedMsg.linePa);
                            }
                        }
                    }
                }
                completeRecallResponse(ownerLocalPa, resp);
            });
    } else {
        // Write recall: ReadUnique with RecallUnique proxy op
        if (_verboseLog) {
        DPRINTF(RubyEP, "[RECALL-DIAG] node=%d initiating ReadUnique recall PA=0x%lx\n",
                _nodeId, recallMsg.linePa);
        }
        DPRINTF(RubyEP,
                     "[RECALL-START-ERR] node=%d kind=ReadUnique linePA=0x%lx localPA=0x%lx reqId=%lu curT=%lu\n",
                     _nodeId, recallMsg.linePa, ownerLocalPa,
                      recallMsg.reqId, curTick());

        // R2: Clear stale recall capture data before initiating new recall
        setRecallCaptureData(DataBlock(64), false);
        _epRnfCtrl->startReadUnique(ownerLocalPa,
            [this, capturedMsg, ownerLocalPa](bool success, const DataBlock &capturedData,
                                bool capturedDataValid) {
                inform(
                             "[RECALL-PROXY-CALLBACK] node=%d homePA=0x%lx "
                             "reqId=%lu success=%d dataValid=%d tick=%lu\n",
                             _nodeId, capturedMsg.linePa, capturedMsg.reqId,
                             success ? 1 : 0,
                              capturedDataValid ? 1 : 0, curTick());
                // HA-only: a unique recall must actually drop this node's copy so
                // a later local read misses and re-fetches from Home. The CHI
                // proxy scrubs the TBE, but the L1 line may survive; deallocate
                // it and retire the HA residency/probe metadata.
                if (_haEndpointEnabled) {
                    _haNodeResident.erase(ownerLocalPa);
                    for (int socket = 0; socket < _numSockets; ++socket)
                        _haRequesterLines.erase({socket, ownerLocalPa});
                }
                if (_verboseLog) {
                DPRINTF(RubyEP, "[RECALL-DIAG] node=%d ReadUnique callback success=%d\n",
                        _nodeId, success);
                }
                DPRINTF(RubyEP,
                             "[RECALL-CB-ERR] node=%d kind=ReadUnique linePA=0x%lx reqId=%lu success=%d valid=%d curT=%lu\n",
                             _nodeId, capturedMsg.linePa, capturedMsg.reqId,
                             success ? 1 : 0,
                              capturedDataValid ? 1 : 0, curTick());
                OuterRecallResponse resp;
                resp.linePa = capturedMsg.linePa;
                resp.ownerNode = capturedMsg.ownerNode;
                resp.homeNode = capturedMsg.homeNode;
                resp.epoch = capturedMsg.epoch;
                resp.reqId = capturedMsg.reqId;
                resp.sourceSocket = capturedMsg.sourceSocket;
                resp.ackReceived = success;
                resp.dataReturned = capturedMsg.dataNeeded &&
                    resp.ackReceived && capturedDataValid;
                if (resp.dataReturned) {
                    if (capturedDataValid && !resp.hasDataPayload)
                        resp.dataPayload = capturedData;
                    resp.hasDataPayload = true;
                }
                // C4: Direct-forward data to requester (requester ≠ owner ≠ home)
                {
                    bool canForward = params().direct_fwd &&
                                      (capturedMsg.requesterNode >= 0 &&
                                       capturedMsg.requesterNode != capturedMsg.ownerNode &&
                                       capturedMsg.requesterNode != capturedMsg.homeNode);
                    if (canForward && resp.dataReturned && capturedMsg.requesterNode >= 0) {
                        if (getUBAdapter(0)) {
                            CoherenceMessage directData;
                            directData.h.type = CoherenceMessageType::ReadResp;
                            directData.h.srcNode = _nodeId;
                            directData.h.srcSocket = 0;
                            directData.h.dstNode = capturedMsg.requesterNode;
                            directData.h.dstSocket = capturedMsg.requesterSocket;
                            directData.h.homeNode = capturedMsg.homeNode;
                            directData.h.homeSocket = 0;
                            directData.h.homeLinePa = capturedMsg.linePa;
                            directData.h.epoch = capturedMsg.epoch;
                            // C4: reqId=0 so this ReadResp is NOT consumed
                            // by the requester's synchronous sendReadReq poll.
                            directData.h.reqId = 0;
                            directData.h.flags = static_cast<uint32_t>(CFLAG_DATA_FORWARDED)
                                               | static_cast<uint32_t>(CFLAG_HAS_DATA)
                                               | static_cast<uint32_t>(CFLAG_DATA_RETURNED);
                            memcpy(directData.b.readResp.grantData,
                                   resp.dataPayload.getData(0, 64), 64);
                            getUBAdapter(0)->sendDirectData(directData);
                            resp.dataForwarded = true;
                            resp.dataForwardedTo = capturedMsg.requesterNode;
                            if (_verboseLog) {
                            DPRINTF(RubyEP, "[C4-FORWARD] RU node=%d forward data to requester=%d PA=0x%lx\n",
                                    _nodeId, capturedMsg.requesterNode, capturedMsg.linePa);
                            }
                        }
                    }
                }
                if(_haEndpointEnabled) invalidateHADataCaches(ownerLocalPa,
                    [this,ownerLocalPa,resp]{ completeRecallResponse(ownerLocalPa,resp); });
                else completeRecallResponse(ownerLocalPa, resp);
            });
    }

    // Return true: recall initiated asynchronously.
    // The callback will send the response to the home UBCC.
    return true;
}

RequesterLineSnapshot
EPBackend::inspectRecallCustody(uint64_t localPa) const
{
    auto it = _recallCustody.find(localPa);
    if (it != _recallCustody.end() && !it->second.persisted)
        return it->second.permission;
    RequesterLineSnapshot empty{};
    empty.valid = false;
    return empty;
}

void
EPBackend::completeRecallResponse(uint64_t localPa,
                                  const OuterRecallResponse &response)
{
    auto it = _recallCustody.find(localPa);
    if (it != _recallCustody.end()) {
        auto &custody = it->second;
        fatal_if(custody.permission.epoch != response.epoch ||
                     custody.reqId != response.reqId,
                 "Recall completion changed custody PA=%#lx", localPa);
        if (!response.dataReturned && !custody.persisted) {
            // HN miss is not proof of persistence: the replacement payload can
            // still be travelling to EPSNF. Keep the exact recall pending until
            // OwnerWriteback's ACK proves Home has published those bytes.
            custody.response = response;
            custody.waiting = true;
            inform("[RECALL-CUSTODY-WAIT] node=%d PA=%#lx epoch=%lu reqId=%lu\n",
                   _nodeId, localPa, response.epoch, response.reqId);
            return;
        }
        _recallCustody.erase(it);
    }
    sendRecallResponse(response);
}

bool
EPBackend::sendRecallResponse(const OuterRecallResponse &response)
{
    for(const char *kind:{"recall_shared","recall_unique"}) {
        auto i=_llscControls.find({kind,response.reqId,response.linePa});
        if(i!=_llscControls.end()) traceLLSCControl(kind,response.reqId,response.linePa,
            i->second.localPa,i->second.socket,i->second.hadCopy,true);
    }
    if (_verboseLog) {
    DPRINTF(RubyEP, "[RECALL-RESP] node=%d PA=0x%lx homeNode=%d dataReturned=%d\n",
            _nodeId, response.linePa, response.homeNode, response.dataReturned);
    }
    DPRINTF(RubyEP,
                 "[RECALL-RESP-ERR] node=%d PA=0x%lx homeNode=%d reqId=%lu dataReturned=%d curT=%lu\n",
                 _nodeId, response.linePa, response.homeNode,
                 response.reqId, response.dataReturned ? 1 : 0, curTick());
    DPRINTF(RubyEP,
            "EPBackend node_id=%d: sendRecallResponse "
            "PA=0x%lx homeNode=%d dataReturned=%d hasData=%d\n",
            _nodeId, response.linePa, response.homeNode,
            response.dataReturned, response.hasDataPayload);

    // Store for inspection
    _lastRecallResponse = response;
    _recallResponseSentCount++;
    _pendingRecalls.erase(std::make_tuple(response.linePa, response.homeNode,
                                         response.epoch, response.reqId,
                                         response.sourceSocket));

    // NOTE: active recall tracking is NOT cleared here.
    // The SnpCleanInvalid from the RECALL arrives AFTER sendRecallResponse
    // (HN-F invalidates the old copy after granting to the new owner).
    // The entry is cleared when the SnpCleanInvalid is handled in
    // EPRNFController::handleSnpCleanInvalid via clearActiveRecall().

    if (!getUBAdapter(response.sourceSocket)) {
        fatal("EPBackend node_id=%d: UBAdapter required for recall response "
              "PA=0x%lx homeNode=%d sourceSocket=%d\n",
              _nodeId, response.linePa, response.homeNode,
              response.sourceSocket);
    }
    // RecallResp returns to the home directory plane; derive its socket from the
    // home line PA so it routes to ubio(homeNode, homeSocket) and matches the
    // outstanding RECALL there (hardcoding 0 stranded cross-socket recalls).
    int rrHomeSocket = _addrMap.homeSocket(response.homeNode, response.linePa);
    if (rrHomeSocket < 0) rrHomeSocket = 0;
    bool ok = getUBAdapter(response.sourceSocket)->sendRecallResp(
        response.linePa, response.ownerNode, response.ackReceived,
        response.dataReturned,
        response.epoch, response.reqId,
        response.hasDataPayload ? &response.dataPayload : nullptr,
        response.homeNode, rrHomeSocket);

    if (!ok) {
        warn("EPBackend node_id=%d: home UBCC rejected recall response "
             "PA=0x%lx\n", _nodeId, response.linePa);
    }

    return ok;
}

bool
EPBackend::hasActiveRecall(uint64_t pa) const
{
    return _activeRecallPAs.find(pa) != _activeRecallPAs.end();
}

void
EPBackend::clearActiveRecall(uint64_t pa)
{
    auto erased = _activeRecallPAs.erase(pa);
    if (erased) {
        if (_verboseLog) {
        DPRINTF(RubyEP, "[RECALL-DIAG] node=%d active-recall-clear PA=0x%lx\n",
                _nodeId, pa);
        }
    }
}

bool
EPBackend::hasRequesterExclusive(uint64_t pa) const
{
    auto it = _requesterLines.find(pa);
    if (it == _requesterLines.end()) {
        if (_verboseLog) {
        DPRINTF(RubyEP, "[RE-DIAG] node=%d hasRequesterExclusive PA=0x%lx -> FALSE "
               "(no entry, total=%zu)\n",
               _nodeId, pa, _requesterLines.size());
        }
        return false;
    }
    int st = static_cast<int>(it->second.state);
    bool result = (it->second.state == RequesterLineState::R_E ||
                    it->second.state == RequesterLineState::R_M);
    if (_verboseLog) {
    DPRINTF(RubyEP, "[RE-DIAG] node=%d hasRequesterExclusive PA=0x%lx -> %s "
           "(state=%d, lineAddr=0x%lx)\n",
           _nodeId, pa, result ? "TRUE" : "FALSE",
           st, it->second.lineAddr);
    }
    return result;
}

// ---- M7: Writeback / Evict ----

void
EPBackend::handleHomeWritebackComplete(uint64_t homePa)
{
        if (_verboseLog) DPRINTF(RubyEP, "[EP-HOME-WB] node=%d pa=0x%lx\n", _nodeId, homePa);
    // v4-dual-socket: Send HomeWritebackNotify through adapter instead of
    // For single-socket backward compat, homeSocket = 0.
    int homeSocket = _addrMap.homeSocket(_nodeId, homePa);
    if (homeSocket < 0) homeSocket = 0;
    sendHomeWritebackNotify(homePa, homeSocket);
}

int
EPBackend::handleWriteback(uint64_t line_pa, bool keepAsClean,
                           const uint8_t *dirtyData,
                           const WritebackQueryMeta *queryMeta,
                           uint64_t *outQueryReqId,
                           uint64_t cachedQlmReqId,
                           int sourceSocket, uint64_t *ioWritebackReqId)
{
    DPRINTF(RubyEP,
            "EPBackend node_id=%d: handleWriteback PA=0x%lx "
            "keepAsClean=%d hasData=%d cachedQlmReqId=%lu\n",
            _nodeId, line_pa, keepAsClean,
            dirtyData != nullptr, cachedQlmReqId);

    // Validate DSM address (Q2: accept cross-node PAs)
    if (!isDsmAddrCrossNode(line_pa)) {
        fatal("EPBackend node_id=%d: non-DSM address on writeback path "
              "PA=0x%lx\n", _nodeId, line_pa);
    }

    int homeNode = homeNodeCrossNode(line_pa);
    if (homeNode < 0) {
        fatal("EPBackend node_id=%d: invalid home node for writeback "
              "PA=0x%lx\n", _nodeId, line_pa);
    }

    uint64_t offset = _addrMap.dsmOffset(line_pa);
    int homeSocket = _addrMap.homeSocket(_nodeId, line_pa);
    if (homeSocket < 0) homeSocket = 0;

    uint64_t epochVal = 0;
    int requesterNode = _nodeId;
    auto it = _requesterLines.find(line_pa);

    if (queryMeta && queryMeta->valid) {
        // Phase 2 async: use pre-resolved metadata — skip QLM entirely
        epochVal = queryMeta->epochVal;
        requesterNode = queryMeta->requesterNode;
        DPRINTF(RubyEP,
            "[EP-WB-CACHED-META] node=%d pa=0x%lx epoch=%lu owner=%d keepAsClean=%d\n",
            _nodeId, line_pa, epochVal, requesterNode, keepAsClean);
    } else if (it != _requesterLines.end()) {
        epochVal = it->second.epoch;
    } else {
        // Query home UBCC via async QLM (Phase 2)
        uint64_t qEpoch = 0;
        int qOwnerNode = -1;
        bool qFound = false;
        UBAdapter *wa = getUBAdapter(sourceSocket);
        if (wa) {
            int qRet = wa->sendQueryLineMetaReq(line_pa, homeNode, homeSocket,
                                                qEpoch, qOwnerNode, qFound,
                                                outQueryReqId,
                                                cachedQlmReqId);
            if (qRet == -2) {
                // QLM is in-flight (or re-check with cachedReqId returned -2
                // meaning the response hasn't arrived yet).  Caller must retry.
                DPRINTF(RubyEP,
                    "[EP-QLM-PENDING] node=%d pa=0x%lx cachedReqId=%lu\n",
                    _nodeId, line_pa, cachedQlmReqId);
                return -2;
            }
        }
        if (qFound && qOwnerNode >= 0) {
            epochVal = qEpoch;
            requesterNode = qOwnerNode;
        } else {
            // ── Phase 2 corrective: found=false, owner<0, epoch=0 ──
            // These are terminal failures.  Do NOT fabricate an epoch and
            // do NOT silently drop dirty data.  Report explicit diagnostics
            // and return a definitive failure so the caller can retire the
            // pending writeback with audit evidence.
            warn(
                "[EP-WB-QLM-FAIL] node=%d pa=0x%lx found=%d owner=%d epoch=%lu "
                "cachedReqId=%lu — terminal, NOT fabricating epoch\n",
                _nodeId, line_pa, qFound ? 1 : 0, qOwnerNode, qEpoch,
                cachedQlmReqId);
            return -3;   // terminal failure — retire pending writeback
        }
    }

    return handleWritebackWithMeta(line_pa, keepAsClean, dirtyData,
                                    epochVal, requesterNode, sourceSocket,
                                    ioWritebackReqId);
}

int
EPBackend::handleWritebackWithMeta(uint64_t line_pa, bool keepAsClean,
                                    const uint8_t *dirtyData,
                                    uint64_t epochVal, int requesterNode,
                                    int sourceSocket,
                                    uint64_t *ioWritebackReqId)
{
    DPRINTF(RubyEP,
            "EPBackend node_id=%d: handleWritebackWithMeta PA=0x%lx "
            "epoch=%lu requester=%d keepAsClean=%d\n",
            _nodeId, line_pa, epochVal, requesterNode, keepAsClean);

    int homeNode = homeNodeCrossNode(line_pa);
    if (homeNode < 0) {
        fatal("EPBackend node_id=%d: invalid home node for writeback "
              "PA=0x%lx\n", _nodeId, line_pa);
    }
    uint64_t offset = _addrMap.dsmOffset(line_pa);
    int homeSocket = _addrMap.homeSocket(_nodeId, line_pa);
    if (homeSocket < 0) homeSocket = 0;
    uint64_t homePa = _addrMap.buildDsmPA(homeNode, homeNode, offset, homeSocket);

    if (_verboseLog) {
    DPRINTF(RubyEP, "[EP-HANDLE-WB] node=%d pa=0x%lx epoch=%lu requester=%d keepAsClean=%d\n",
            _nodeId, line_pa, epochVal, requesterNode, keepAsClean);
    }

    // Build writeback message envelope
    _lastWritebackMsg.linePa = homePa;
    _lastWritebackMsg.requesterNode = requesterNode;
    _lastWritebackMsg.homeNode = homeNode;
    _lastWritebackMsg.epoch = epochVal;
    _lastWritebackMsg.keepAsClean = keepAsClean;

    UBAdapter *adapter = getUBAdapter(sourceSocket);
    if (!adapter) {
        fatal("EPBackend node_id=%d: UBAdapter required for writeback "
              "PA=0x%lx homeNode=%d sourceSocket=%d\n",
              _nodeId, line_pa, homeNode, sourceSocket);
    }
    int wbRet = adapter->sendWritebackReq(
        homePa, requesterNode, epochVal, UBWritebackKind::OwnerWriteback,
        keepAsClean ? UBWriteDisposition::KeepClean
                    : UBWriteDisposition::DropOwner,
        ~0ULL, homeNode, homeSocket,
        dirtyData, ioWritebackReqId);
    bool wbPending = (wbRet == -2);
    bool ok = (wbRet > 0);
    if (wbPending) {
        DPRINTF(RubyEP,
                     "[EP-WB-PENDING] node=%d pa=0x%lx home=%d epoch=%lu\n",
                     _nodeId, homePa, homeNode, epochVal);
    }

    // Build ack envelope
    _lastAckMsg.linePa = homePa;
    _lastAckMsg.homeNode = homeNode;
    _lastAckMsg.epoch = epochVal;
    _lastAckMsg.success = ok || wbPending;

    // Update requester bookkeeping based on result
    auto it = _requesterLines.find(line_pa);
    if (ok) {
        _writebackCount++;
        if (!_haEndpointEnabled) {
            auto custody = _recallCustody.find(line_pa);
            if (custody != _recallCustody.end() &&
                custody->second.permission.epoch == epochVal &&
                requesterNode == _nodeId && dirtyData) {
                custody->second.persisted = true;
                if (custody->second.waiting) {
                    const auto response = custody->second.response;
                    inform("[RECALL-CUSTODY-PUBLISHED] node=%d PA=%#lx epoch=%lu reqId=%lu\n",
                           _nodeId, line_pa, epochVal, response.reqId);
                    completeRecallResponse(line_pa, response);
                }
            }
        }
        if (it != _requesterLines.end() && it->second.epoch == epochVal) {
            if (keepAsClean) {
                // Owner retains clean exclusive (G_E)
                it->second.state = RequesterLineState::R_E;
                if (_verboseLog) {
                DPRINTF(RubyEP, "[RE-DIAG] node=%d line 0x%lx -> R_E (writeback keepAsClean)\n",
                        _nodeId, line_pa);
                }
            } else {
                // Owner drops the line (R_I)
                it->second.state = RequesterLineState::R_I;
            }
        }
    }

    DPRINTF(RubyEP,
            "EPBackend node_id=%d: handleWriteback PA=0x%lx complete "
            "ok=%d keepAsClean=%d\n",
            _nodeId, line_pa, ok, keepAsClean);

    return wbPending ? -2 : (ok ? 1 : 0);
}

bool
EPBackend::enqueueStoreCommit(uint64_t homePa, int homeNode, int homeSocket,
                              int sourceSocket, uint64_t commitId)
{
    fatal_if((homePa & 63) || !commitId,
             "EPBackend: invalid store queue address/identity");
    if (!canEnqueueStoreCommit(homePa, homeNode, homeSocket)) {
        ++_storeQueueRejected;
        inform("[STORE-ORDER] event=reject node=%d home=%d socket=%d pa=%#lx "
               "source=%d id=%lu depth=%zu rejected=%lu\n", _nodeId, homeNode,
               homeSocket, homePa, sourceSocket, commitId, _storeQueueDepth,
               _storeQueueRejected);
        return false;
    }
    auto &queue = _storeCommitQueues[{homeNode, homeSocket, homePa}];
    const StoreIdentity identity{sourceSocket, commitId};
    fatal_if(std::find(queue.begin(), queue.end(), identity) != queue.end(),
             "EPBackend: duplicate store queue registration id=%lu", commitId);
    queue.push_back(identity);
    ++_storeQueueDepth;
    _storeQueueHighWater = std::max(_storeQueueHighWater, _storeQueueDepth);
    DPRINTF(RubyEP, "[STORE-ORDER] event=enqueue node=%d home=%d socket=%d "
            "pa=%#lx source=%d id=%lu depth=%lu\n", _nodeId, homeNode,
            homeSocket, homePa, sourceSocket, commitId, queue.size());
    return true;
}

bool
EPBackend::canEnqueueStoreCommit(uint64_t homePa, int homeNode,
                                 int homeSocket) const
{
    const auto i = _storeCommitQueues.find({homeNode, homeSocket, homePa});
    return _storeQueueDepth < _storeQueueTotalCapacity &&
        (i == _storeCommitQueues.end() || i->second.size() < _storeQueueCapacity);
}

bool
EPBackend::storeCommitIsHead(uint64_t homePa, int homeNode, int homeSocket,
                             int sourceSocket, uint64_t commitId) const
{
    const auto it = _storeCommitQueues.find({homeNode, homeSocket, homePa});
    fatal_if(it == _storeCommitQueues.end(),
             "EPBackend: unregistered store commit id=%lu", commitId);
    return it->second.front() == StoreIdentity(sourceSocket, commitId);
}

void
EPBackend::completeStoreCommit(uint64_t homePa, int homeNode, int homeSocket,
                               int sourceSocket, uint64_t commitId)
{
    fatal_if(!storeCommitIsHead(homePa, homeNode, homeSocket,
                                sourceSocket, commitId),
             "EPBackend: out-of-order store completion id=%lu", commitId);
    auto it = _storeCommitQueues.find({homeNode, homeSocket, homePa});
    it->second.pop_front();
    --_storeQueueDepth;
    finishOuterChild(cc::order::Child{cc::order::ChildKind::StoreCommit,
        static_cast<uint16_t>(homeNode), static_cast<uint16_t>(homeSocket),
        static_cast<uint16_t>(sourceSocket), commitId});
    DPRINTF(RubyEP, "[STORE-ORDER] event=complete node=%d home=%d socket=%d "
            "pa=%#lx source=%d id=%lu depth=%lu\n", _nodeId, homeNode,
            homeSocket, homePa, sourceSocket, commitId, it->second.size());
    if (it->second.empty())
        _storeCommitQueues.erase(it);
}

int
EPBackend::commitStore(uint64_t homePa, int requesterNode,
                       uint64_t permissionEpoch, uint64_t commitId,
                       uint64_t byteMask, const uint8_t *data,
                       int homeNode, int homeSocket, int sourceSocket,
                       uint64_t &ioWritebackReqId)
{
    fatal_if(!data || byteMask == 0 || requesterNode < 0 || commitId == 0,
             "EPBackend node_id=%d: invalid StoreCommit identity/data "
             "PA=0x%lx requester=%d epoch=%lu commitId=%lu mask=0x%lx",
             _nodeId, homePa, requesterNode, permissionEpoch, commitId,
             byteMask);
    UBAdapter *adapter = getUBAdapter(sourceSocket);
    fatal_if(!adapter,
             "EPBackend node_id=%d: no StoreCommit adapter socket=%d",
             _nodeId, sourceSocket);
    fatal_if(ioWritebackReqId != 0 && ioWritebackReqId != commitId,
             "EPBackend node_id=%d: StoreCommit retry identity changed "
             "wire=%lu commit=%lu", _nodeId, ioWritebackReqId, commitId);
    ioWritebackReqId = commitId;
    if (!storeCommitIsHead(homePa, homeNode, homeSocket,
                           sourceSocket, commitId))
        return -2;
    return adapter->sendWritebackReq(
        homePa, requesterNode, permissionEpoch, UBWritebackKind::StoreCommit,
        UBWriteDisposition::MemoryOnly, byteMask, homeNode, homeSocket, data,
        &ioWritebackReqId);
}

int
EPBackend::publishInternalWriteback(uint64_t homePa, uint64_t publicationId,
                                    uint64_t byteMask, const uint8_t *data,
                                    int homeNode, int homeSocket,
                                    int sourceSocket,
                                    uint64_t &ioWritebackReqId,
                                    uint64_t parentReqId,
                                    uint64_t parentEpoch)
{
    fatal_if(!data || byteMask == 0 || publicationId == 0,
             "EPBackend node_id=%d: invalid internal publication PA=0x%lx "
             "id=%lu mask=0x%lx", _nodeId, homePa, publicationId, byteMask);
    UBAdapter *adapter = getUBAdapter(sourceSocket);
    fatal_if(!adapter,
             "EPBackend node_id=%d: no internal publication adapter socket=%d",
             _nodeId, sourceSocket);
    fatal_if(ioWritebackReqId != 0 && ioWritebackReqId != publicationId,
             "EPBackend node_id=%d: internal publication identity changed "
             "wire=%lu publication=%lu", _nodeId, ioWritebackReqId,
             publicationId);
    ioWritebackReqId = publicationId;
    return adapter->sendWritebackReq(
        homePa, -1, 0, UBWritebackKind::InternalPublication,
        UBWriteDisposition::MemoryOnly, byteMask, homeNode, homeSocket, data,
        &ioWritebackReqId, parentReqId, parentEpoch);
}

bool
EPBackend::getPendingInvalidation(uint64_t localPa, int socket,
                                  OuterInvalidateMsg &message) const
{
    auto it = _pendingInvalidations.find(HALineKey{socket, localPa});
    if (it == _pendingInvalidations.end() || it->second.complete)
        return false;
    message = it->second.message;
    return true;
}

bool
EPBackend::handleEvict(uint64_t line_pa)
{
    DPRINTF(RubyEP,
            "EPBackend node_id=%d: handleEvict PA=0x%lx\n",
            _nodeId, line_pa);

    // Validate DSM address (Q2: accept cross-node PAs)
    if (!isDsmAddrCrossNode(line_pa)) {
        fatal("EPBackend node_id=%d: non-DSM address on evict path "
              "PA=0x%lx\n", _nodeId, line_pa);
    }

    int homeNode = homeNodeCrossNode(line_pa);
    if (homeNode < 0) {
        fatal("EPBackend node_id=%d: invalid home node for evict "
              "PA=0x%lx\n", _nodeId, line_pa);
    }

    // Translate PA to home node's view
    uint64_t offset = _addrMap.dsmOffset(line_pa);
    int homeSocket = _addrMap.homeSocket(_nodeId, line_pa);
    if (homeSocket < 0) homeSocket = 0;
    uint64_t homePa = _addrMap.buildDsmPA(homeNode, homeNode, offset, homeSocket);

    // Look up requester entry to get epoch
    uint64_t epochVal = 0;
    auto it = _requesterLines.find(line_pa);
    if (it != _requesterLines.end()) {
        epochVal = it->second.epoch;
    } else {
        _epochCounter++;
        epochVal = _epochCounter;
    }

    // Build evict message envelope
    _lastEvictMsg.linePa = homePa;
    _lastEvictMsg.evictingNode = _nodeId;
    _lastEvictMsg.homeNode = homeNode;
    _lastEvictMsg.epoch = epochVal;

    if (!getUBAdapter(0)) {
        fatal("EPBackend node_id=%d: UBAdapter required for evict "
              "PA=0x%lx homeNode=%d\n",
              _nodeId, line_pa, homeNode);
    }
    int evRet = getUBAdapter(0)->sendEvictReq(homePa, _nodeId, epochVal,
                                              homeNode, homeSocket);
    bool evPending = (evRet == -2);
    bool ok = (evRet > 0);
    if (evPending) {
        DPRINTF(RubyEP,
                     "[EP-EVICT-PENDING] node=%d pa=0x%lx home=%d epoch=%lu\n",
                     _nodeId, homePa, homeNode, epochVal);
    }

    // Build ack envelope
    _lastAckMsg.linePa = homePa;
    _lastAckMsg.homeNode = homeNode;
    _lastAckMsg.epoch = epochVal;
    _lastAckMsg.success = ok || evPending;

    if (ok) {
        _evictCount++;
        if (it != _requesterLines.end()) {
            // Evict means the line is dropped from this node
            it->second.state = RequesterLineState::R_I;
        }
    }

    DPRINTF(RubyEP,
            "EPBackend node_id=%d: handleEvict PA=0x%lx complete ok=%d\n",
            _nodeId, line_pa, ok);

    return ok || evPending;
}

// ---- M8: Global Invalidation Management ----

bool
EPBackend::handleInvalidationRequest(const OuterInvalidateMsg &invMsg)
{
    if (_verboseLog) {
    DPRINTF(RubyEP, "[INVAL-DIAG] node=%d handleInvalidationRequest PA=0x%lx home=%d sharerLocalPA=0x%lx\n",
            _nodeId, invMsg.linePa, invMsg.homeNode, invMsg.sharerLocalPa);
    }
    DPRINTF(RubyEP,
            "EPBackend node_id=%d: handleInvalidationRequest "
            "PA=0x%lx sharerNode=%d homeNode=%d epoch=%lu reqId=%lu\n",
            _nodeId, invMsg.linePa, invMsg.sharerNode,
            invMsg.homeNode, invMsg.epoch, invMsg.reqId);

    // M8 P0-1: Validate — this node must be the invalidation target.
    if (invMsg.sharerNode != _nodeId) {
        fatal("EPBackend node_id=%d: invalidation target mismatch "
              "expected=%d got=%d\n",
              _nodeId, invMsg.sharerNode, _nodeId);
    }

    // Store invalidation message for inspection
    _lastInvalidateMsg = invMsg;
    _invalidationReceivedCount++;

    // Update requester-side bookkeeping. Capture the PRE-invalidation state so
    // we can tell whether this node actually held a copy of the line.
    uint64_t lookupPa = (invMsg.sharerLocalPa != 0)
                           ? invMsg.sharerLocalPa
                           : invMsg.linePa;
    bool hadLocalCopy = false;
    const HALineKey invKey{invMsg.sourceSocket, lookupPa};
    auto pendingInv = _pendingInvalidations.find(invKey);
    if (pendingInv != _pendingInvalidations.end()) {
        const auto &original = pendingInv->second.message;
        // R_I blocks new local accesses, but is NOT proof of CHI completion.
        if (original.reqId != invMsg.reqId || original.epoch != invMsg.epoch ||
            original.homeNode != invMsg.homeNode ||
            original.linePa != invMsg.linePa)
            return false; // transport retains a different control generation
        if (!pendingInv->second.complete)
            return true; // exact retransmission joins the original barrier
        OuterInvalidationAck ack;
        ack.linePa = original.linePa;
        ack.ackNode = _nodeId;
        ack.homeNode = original.homeNode;
        ack.sourceSocket = original.sourceSocket;
        ack.epoch = original.epoch;
        ack.reqId = original.reqId;
        if (sendInvalidationAck(ack)) _pendingInvalidations.erase(pendingInv);
        return true;
    }
    {
        const HALineKey haKey{invMsg.sourceSocket, lookupPa};
        auto it = _haEndpointEnabled ? _haRequesterLines.find(haKey)
                                     : _haRequesterLines.end();
        if (_haEndpointEnabled && it != _haRequesterLines.end()) {
            RequesterLineState st = it->second.state;
            hadLocalCopy = (st == RequesterLineState::R_S ||
                            st == RequesterLineState::R_E ||
                            st == RequesterLineState::R_M) &&
                           hasHADataCacheLine(invMsg.sourceSocket, lookupPa);
            it->second.state = RequesterLineState::R_I;
        } else if (!_haEndpointEnabled) {
            auto legacy = _requesterLines.find(lookupPa);
            if (legacy != _requesterLines.end()) {
                // A copy is held only in R_S/R_E/R_M. R_I means already invalid
                // and R_WAIT_GRANT means no copy has been installed yet.
                RequesterLineState st = legacy->second.state;
                hadLocalCopy = (st == RequesterLineState::R_S ||
                                st == RequesterLineState::R_E ||
                                st == RequesterLineState::R_M);
                legacy->second.state = RequesterLineState::R_I;
            }
        }
    }

// If a SnpCleanInvalid-upgrade is currently held for this line, do NOT
    // issue startCleanUnique to the local HN-F.
    if (_epRnfCtrl) {
        // If the held upgrade was rejected by the home, abandon this upgrade.
        // Send SnpResp_I to the local HN-F so its CleanUnique #1 completes as
        // stale (CompUCRespStale) — L2 learns it did NOT get exclusive, so the
        // store will retry with a fresh ReadUnique/CleanUnique. This is safe
        // (no split-brain): L2 knows it doesn't own the line. Also send
        // InvalidateAck directly (bypass startCleanUnique — no second
        // CleanUnique to the HN-F). After the store retries, a new upgrade
        // request will be issued when the line is re-fetched.
        if (_epRnfCtrl->isHeldUpgradeRejected(lookupPa)) {
            // TC16 dual-upgrade race LOSER path (abandon-and-downgrade).
            //
            // Our global OuterUpgradeReq was rejected by home because another
            // node won the race and took ownership. The winner's write made our
            // shared (SC) copy STALE, so an upgrade (S->M) is no longer valid —
            // we must recall the winner's fresh data (I->M) instead. But the L2
            // requestor already issued a local CleanUnique that is parked at the
            // local HN-F (BUSY_BLKD) waiting for our held SnpResp_I.
            //
            // We therefore release the held snoop with SnpResp_I marked STALE.
            // The local HN-F, seeing stale on a CleanUnique's terminating snoop
            // response, removes the requestor from dir_sharers and completes the
            // CleanUnique as Comp_UC(stale=1). The L2 detects stale and re-issues
            // a fresh ReadUnique, which recalls the winner's data from home. No
            // split-brain: the L2 never enters UC on the stale completion.
            //
            // We also ack the winner directly so its invalidation fanout drains
            // (bypassing startCleanUnique — there is no second CleanUnique).
            DPRINTF(RubyEP,
                    "EPBackend node_id=%d: InvalidateReq PA=0x%lx — held "
                    "upgrade rejected; abandon via stale SnpResp_I + ack winner\n",
                    _nodeId, lookupPa);
            MachineID hnfDest = _epRnfCtrl->getHeldUpgradeHnfDest(lookupPa);
            uint64_t hnfRaw = ((uint64_t)hnfDest.type << 24) | hnfDest.num;
            _epRnfCtrl->clearHeldUpgrade(lookupPa);
            sendSnpRespIForRejected(lookupPa, hnfRaw);  // stale=true
            OuterInvalidationAck ack;
            ack.linePa = invMsg.linePa;
            ack.ackNode = _nodeId;
            ack.homeNode = invMsg.homeNode;
            ack.sourceSocket = invMsg.sourceSocket;
            ack.epoch = invMsg.epoch;
            ack.reqId = invMsg.reqId;
            sendInvalidationAck(ack);
            return true;
        }
        // Held upgrade still pending (not rejected) — defer the InvalidateReq
        // until the held snoop is resolved.
        if (_epRnfCtrl->hasHeldUpgrade(lookupPa)) {
            DPRINTF(RubyEP,
                    "EPBackend node_id=%d: deferring InvalidateReq PA=0x%lx — "
                    "held snoop in progress\n",
                    _nodeId, lookupPa);
            _deferredInvalidationReqs[lookupPa] = invMsg;
            return true;
        }
    }

    // fix (stale-sharer invalidation): if this node holds NO local copy of the
    // line (already recalled / evicted / never had one) and has no held upgrade
    // snoop in progress, there is nothing to CleanUnique. startCleanUnique would
    // stall forever (its callback never fires with no line to clean), leaving
    // the home's INVALIDATE outstanding stuck in WAITING_ALL_ACKS and
    // deadlocking all later upgrades (TC98). Invalidating an already-absent copy
    // is idempotent, so ack immediately. This is the requester-side complement
    // to keeping the home directory's sharer mask fresh: even if a stale sharer
    // slips into the target mask, the invalidation still drains.
    if (!hadLocalCopy && !_haEndpointEnabled) {
        if (_verboseLog) {
        DPRINTF(RubyEP, "[INVAL-DIAG] node=%d no local copy PA=0x%lx — immediate ack "
               "(stale sharer)\n",
               _nodeId, lookupPa);
        }
        DPRINTF(RubyEP,
                "EPBackend node_id=%d: InvalidateReq PA=0x%lx — no local copy, "
                "acking immediately (idempotent)\n",
                _nodeId, lookupPa);
        OuterInvalidationAck ack;
        ack.linePa = invMsg.linePa;
        ack.ackNode = _nodeId;
        ack.homeNode = invMsg.homeNode;
        ack.sourceSocket = invMsg.sourceSocket;
        ack.epoch = invMsg.epoch;
        ack.reqId = invMsg.reqId;
        sendInvalidationAck(ack);
        return true;
    }

    traceLLSCControl("invalidate",invMsg.reqId,invMsg.linePa,lookupPa,invMsg.sourceSocket,hadLocalCopy);
    // [DIAG] dense state dump at the invalidation decision point (diagnostic
    // only; no behaviour change). Captures the exact local state that decides
    // whether we immediate-ack (no local copy) or take the CleanUnique barrier.
    {
        int rs = -1;
        auto lg = _requesterLines.find(lookupPa);
        if (lg != _requesterLines.end()) rs = static_cast<int>(lg->second.state);
        int held = _epRnfCtrl ? (int)_epRnfCtrl->hasHeldUpgrade(lookupPa) : -1;
        warn("[DIAG-INVAL] node=%d lookupPa=0x%lx homePa=0x%lx reqId=%llu epoch=%llu "
             "hadLocalCopy=%d reqState=%d pendingRead=%d pendingInval=%d deferred=%d held=%d tick=%llu\n",
             _nodeId, lookupPa, invMsg.linePa,
             (unsigned long long)invMsg.reqId, (unsigned long long)invMsg.epoch,
             (int)hadLocalCopy, rs,
             (int)_pendingReadTxns.count(invMsg.linePa),
             (int)_pendingInvalidations.count(invKey),
             (int)_deferredInvalidationReqs.count(lookupPa),
             held, (unsigned long long)curTick());
    }

    // ---- v4 (§4.2.4): FIXED — use EP-RNF.startCleanUnique, wait for
    // callback before sending invalidation ack.  Previous code directly
    // ack'd, bypassing HN-F and losing grant/invalidation serialization.
    if (_epRnfCtrl) {
        // Capture invMsg by value for the callback
        OuterInvalidateMsg capturedMsg = invMsg;
        _pendingInvalidations.emplace(invKey, PendingInvalidation{invMsg, false});
        if (_verboseLog) {
        DPRINTF(RubyEP, "[INVAL-DIAG] node=%d calling startCleanUnique PA=0x%lx\n",
                _nodeId, capturedMsg.sharerLocalPa);
        }
        _epRnfCtrl->startCleanUnique(
            capturedMsg.sharerLocalPa,
            [this, capturedMsg, invKey](bool ok) {
                if (_verboseLog) {
                DPRINTF(RubyEP, "[INVAL-DIAG] node=%d startCleanUnique callback PA=0x%lx ok=%d\n",
                        _nodeId, capturedMsg.linePa, ok);
                }
                fatal_if(!ok,
                         "InvalidateOnly failed; refusing outer ACK PA=%#lx",
                         capturedMsg.sharerLocalPa);
                // HA-only: the invalidation must actually drop this node's copy
                // so a later local read misses and re-fetches the latest value
                // from Home. The CHI proxy may scrub only the TBE; deallocate
                // the L1 line and retire the HA residency/requester metadata.
                // UBCC keeps its own invalidation bookkeeping and never
                // registers HA data caches, so it must not enter here.
                if (_haEndpointEnabled) {
                    _haNodeResident.erase(capturedMsg.sharerLocalPa);
                    for (int socket = 0; socket < _numSockets; ++socket)
                        _haRequesterLines.erase(
                            {socket, capturedMsg.sharerLocalPa});
                }
                OuterInvalidationAck ack;
                ack.linePa = capturedMsg.linePa;
                ack.ackNode = _nodeId;
                ack.homeNode = capturedMsg.homeNode;
                ack.sourceSocket = capturedMsg.sourceSocket;
                ack.epoch = capturedMsg.epoch;
                ack.reqId = capturedMsg.reqId;
                auto complete=[this,invKey,ack] {
                    _pendingInvalidations.at(invKey).complete = true;
                    if(sendInvalidationAck(ack)) _pendingInvalidations.erase(invKey);
                };
                if(_haEndpointEnabled) invalidateHADataCaches(capturedMsg.sharerLocalPa,complete);
                else complete();
            }, capturedMsg.sourceSocket);
        return true;
    } else {
        fatal("EPBackend node_id=%d: invalidation path requires EP-RNF "
              "controller; direct InvalidateAck would bypass CHI barrier "
              "for PA=0x%lx\n",
              _nodeId, invMsg.linePa);
    }
}

bool
EPBackend::sendInvalidationAck(const OuterInvalidationAck &ack)
{
    auto debug=_llscControls.find({"invalidate",ack.reqId,ack.linePa});
    if(debug!=_llscControls.end()) traceLLSCControl("invalidate",ack.reqId,ack.linePa,
        debug->second.localPa,debug->second.socket,debug->second.hadCopy,true);
    DPRINTF(RubyEP,
            "EPBackend node_id=%d: sendInvalidationAck "
            "PA=0x%lx ackNode=%d homeNode=%d epoch=%lu reqId=%lu\n",
            _nodeId, ack.linePa, ack.ackNode,
            ack.homeNode, ack.epoch, ack.reqId);

    // Store for inspection
    _lastInvalidationAck = ack;
    _invalidationAckSentCount++;

    if (!getUBAdapter(ack.sourceSocket)) {
        fatal("EPBackend node_id=%d: UBAdapter required for invalidation ack "
              "PA=0x%lx homeNode=%d sourceSocket=%d\n",
              _nodeId, ack.linePa, ack.homeNode, ack.sourceSocket);
    }
    int ackHomeSocket = _addrMap.homeSocket(ack.homeNode, ack.linePa);
    if (ackHomeSocket < 0) ackHomeSocket = 0;
    bool ok = getUBAdapter(ack.sourceSocket)->sendInvalidateAck(
        ack.linePa, ack.ackNode, ack.epoch, ack.reqId,
        ack.homeNode, ackHomeSocket);

    if (!ok) {
        warn("EPBackend node_id=%d: home UBCC rejected invalidation ack "
             "PA=0x%lx\n", _nodeId, ack.linePa);
    }

    return ok;
}

// ---- v4: Local Upgrade Management (§4.1.4, §4.2.3) ----

bool
EPBackend::notifyLocalWriteUpgrade(uint64_t line_pa, int homeNode,
                                    int sourceSocket,
                                    int desiredPerm, UpgradeCause cause,
                                     uint64_t &outEpoch, uint64_t &outReqId,
                                     bool *outRejected, bool *outNotSharer,
                                     bool *outDeferred,
                                     bool forceResend,
                                     const cc::order::Stamp &order)
{
    if (outRejected) *outRejected = false;
    if (outNotSharer) *outNotSharer = false;
    if (outDeferred) *outDeferred = false;
    DPRINTF(RubyEP,
            "EPBackend node_id=%d: notifyLocalWriteUpgrade "
            "PA=0x%lx homeNode=%d desiredPerm=%d\n",
             _nodeId, line_pa, homeNode, desiredPerm);

    fatal_if(sourceSocket < 0 || sourceSocket >= _numSockets,
             "EPBackend node_id=%d: invalid upgrade source socket %d PA=0x%lx",
             _nodeId, sourceSocket, line_pa);

    // Translate local PA to home PA
    uint64_t offset = _addrMap.dsmOffset(line_pa);
    int homeSocket = _addrMap.homeSocket(_nodeId, line_pa);
    if (homeSocket < 0) homeSocket = 0;
    uint64_t homePa = _addrMap.buildDsmPA(homeNode, homeNode, offset, homeSocket);

    // Reuse reqId/epoch if an async upgrade is already pending for this line
    // (sendUpgradeReq returned -2 last time). Allocating a fresh reqId on every
    // snoop retry made the home reject the duplicate (existing outstanding) and
    // loop forever (TC3/8/10/11).
    auto put = _pendingUpgradeTxns.find(line_pa);
    const bool hadPending = (put != _pendingUpgradeTxns.end() && put->second.valid);
    fatal_if(hadPending && put->second.sourceSocket != sourceSocket,
             "EPBackend node_id=%d: pending upgrade socket changed PA=0x%lx "
             "old=%d new=%d", _nodeId, line_pa, put->second.sourceSocket,
             sourceSocket);

    uint64_t epochVal;
    uint64_t reqIdVal;
    if (hadPending) {
        epochVal = put->second.epoch;
        reqIdVal = put->second.reqId;
    } else {
        _epochCounter++;
        epochVal = _epochCounter;
        reqIdVal = makeRequesterReqId(_nodeId, _epochCounter);
    }
    const Tick upgradeStartTick = hadPending ? put->second.startTick : curTick();
    // The caller needs the exact stable tuple even while the request is still
    // pending, so a no-response terminal can identify the wire transaction.
    outEpoch = epochVal;
    outReqId = reqIdVal;

    UBAdapter *adapter = getUBAdapter(sourceSocket);
    if (!adapter) {
        fatal("EPBackend node_id=%d: UBAdapter required for upgrade "
              "PA=0x%lx homeNode=%d sourceSocket=%d\n",
              _nodeId, line_pa, homeNode, sourceSocket);
    }

    // Send OuterUpgradeReq to home UBCC via message passing
    OuterUpgradeReq upgradeReq;
    upgradeReq.linePa = homePa;
    upgradeReq.srcNode = _nodeId;
    upgradeReq.epoch = epochVal;
    upgradeReq.reqId = reqIdVal;
    upgradeReq.desiredPerm = desiredPerm;
    upgradeReq.cause = cause;
    _lastUpgradeReq = upgradeReq;

    // Publish the stable tuple before transportSend(). The Port path can
    // deliver an UpgradeResp and re-enter completeHeldUpgrade() before the
    // original sendUpgradeReq() returns. Without this pre-registration, that
    // callback observes no pending transaction and emits a duplicate request
    // with the same reqId; the accepted and temporary-reject responses then
    // race and can drive fresh-reqId churn.
    if (!hadPending) {
        PendingUpgradeTxn txn;
        txn.valid = true;
        txn.linePa = line_pa;
        txn.homeNode = homeNode;
        txn.sourceSocket = sourceSocket;
        txn.epoch = epochVal;
        txn.reqId = reqIdVal;
        txn.startTick = upgradeStartTick;
        txn.acceptedPending = false;
        _pendingUpgradeTxns[line_pa] = txn;
        put = _pendingUpgradeTxns.find(line_pa);
    }

    uint64_t upgradeTargetMask = 0;
    uint64_t committedEpoch = 0;
    // DROP/NO-RESP recovery: when forceResend is set (watchdog fired for a
    // held pending upgrade), retransmit the OuterUpgradeReq with the SAME
    // reqId/epoch instead of merely polling (checkOnly). Reusing the same reqId
    // keeps the home's dedup idempotent: if the original was dropped the home
    // processes it fresh; if it was already accepted the home returns the cached
    // grant (WAITING_CLEAR path) rather than a spurious "existing outstanding"
    // reject. We must NOT allocate a fresh reqId (that churns the home into
    // rejecting every retransmit — the TC3/8/10/11 livelock).
    const bool checkOnly = hadPending && !forceResend;
    if (forceResend) {
        // The first accepted response can still be cached with a non-zero
        // target mask while its later UpgradeAckNotify is the message that was
        // lost. A recovery resend must bypass that stale stage and actually
        // reach the home with the same tuple so it can replay current progress.
        adapter->clearReadyResponsesForLine(
            homePa, CoherenceMessageType::UpgradeResp);
    }
    int upgradeRet = adapter->sendUpgradeReq(
        homePa, _nodeId, epochVal, reqIdVal,
        desiredPerm, static_cast<int>(cause),
        &upgradeTargetMask, &committedEpoch, homeNode, homeSocket,
        checkOnly /*checkOnly: don't re-send an in-flight upgrade*/,
        forceResend /*forceWire: bypass stale accepted-pending response*/, order);
    if (upgradeRet == -2) {
        DPRINTF(RubyEP,
                     "[EP-UPGRADE-PENDING] node=%d pa=0x%lx home=%d epoch=%lu reqId=%lu\n",
                     _nodeId, homePa, homeNode, epochVal, reqIdVal);
        // Save the pending reqId/epoch so the next snoop retry reuses them and
        // hits the cached UpgradeResp, rather than allocating a new reqId that
        // the home rejects (existing outstanding).
        PendingUpgradeTxn txn;
        txn.valid = true;
        txn.linePa = line_pa;
        txn.homeNode = homeNode;
        txn.sourceSocket = sourceSocket;
        txn.epoch = epochVal;
        txn.reqId = reqIdVal;
        txn.startTick = upgradeStartTick;
        txn.acceptedPending = hadPending && put->second.acceptedPending;
        _pendingUpgradeTxns[line_pa] = txn;
        return false;
    }
    if (upgradeRet == -4) {
        if (outDeferred) *outDeferred = true;
        inform("[EP-UPGRADE-DEFERRED] node=%d pa=0x%lx home=%d epoch=%lu "
               "reqId=%lu\n", _nodeId, homePa, homeNode, epochVal, reqIdVal);
        return false;
    }
    // Keep the stable tuple while an accepted upgrade is still waiting for
    // remote invalidation acks. If UpgradeAckNotify is lost, the held-upgrade
    // watchdog must resend the same reqId and let the home replay its current
    // accepted stage. Immediate upgrades have no notification to wait for.
    bool accepted = (upgradeRet > 0);
    if (upgradeRet == 0 && hadPending && put->second.acceptedPending) {
        // Accepted-pending is monotonic for a stable tuple. A temporary reject
        // with the same reqId can be an older duplicate response that arrived
        // after the accepted response; it must not clear the tuple and start
        // fresh-reqId retries while the home is waiting for UpgradeDone.
        warn(
            "[EP-UPGRADE-STALE-REJECT] node=%d pa=0x%lx epoch=%lu reqId=%lu "
            "ignored_after_accepted_pending=1\n",
            _nodeId, homePa, epochVal, reqIdVal);
        return false;
    }
    if (accepted) {
        inform(
            "[EP-PERF] kind=upgrade_network node=%d pa=0x%lx reqId=%lu "
            "start=%lu end=%lu latency_ps=%lu\n",
            _nodeId, homePa, reqIdVal, upgradeStartTick, curTick(),
            curTick() - upgradeStartTick);
    }

    // upgradeRet == 0 means the home explicitly rejected this upgrade (an
    // upgrade for this line is already outstanding for another requester).
    // upgradeRet == -2 means pending (no response yet — possibly dropped),
    // but that path already returned false above without setting rejected.
    // Only an explicit TEMP-REJECT (upgradeRet == 0) sets rejected=true so
    // completeHeldUpgrade can distinguish TEMP-REJECT (exponential backoff)
    // from a still-pending / DROPped upgrade (hold + watchdog resend).
    // (Two requesters upgrading the same line otherwise deadlock: each holds
    // its SnpResp_I waiting for its own upgrade, so neither can be invalidated
    // for the other's upgrade. TC16/25/53 double-upgrade race.)
    if ((upgradeRet == 0 || upgradeRet == -3) && outRejected)
        *outRejected = true;
    // upgradeRet == -3: PERMANENT reject (requester no longer a committed
    // sharer — lost a dual-upgrade race). Caller must abandon + ReadUnique.
    // upgradeRet == 0: TEMPORARY reject (existing outstanding) — retry later.
    if ((upgradeRet == -3) && outNotSharer)
        *outNotSharer = true;

    if (accepted) {
        if (upgradeTargetMask != 0) {
            // Other sharers exist — must invalidate them before Ack(true).
            //
            // fix1 (home-owned invalidation fanout): the InvalidateReq fanout to
            // each target sharer is now emitted by the HOME UBCC when it creates
            // the WAITING_ALL_ACKS outstanding (UBCCController::processOuterUpgradeReq
            // → fanoutInvalidateTargets), unifying it with the plain-INVALIDATE
            // path. The requester side must NOT also fan out here: doing both
            // caused split ownership where, in the hot-line RS/RU + recall +
            // batch-RS-replay interleaving, the fanout could be dropped, orphaning
            // the outstanding (WAITING_ALL_ACKS forever) and deadlocking all later
            // upgrades (TC98 stall at transfer #10). The requester only records
            // the deferred (accepted=false) Ack and waits for the home to signal
            // completion once all acks land.
            if (_verboseLog) {
            DPRINTF(RubyEP, "[UPGRADE-DIAG] node=%d upgrade accepted PENDING PA=0x%lx "
                   "targetMask=0x%lx — home owns fanout (requester defers Ack)\n",
                   _nodeId, line_pa, upgradeTargetMask);
            }

            // Ack is NOT ready yet — will be sent when all acks arrive
            OuterUpgradeAck ack;
            ack.linePa = homePa;
            ack.homeNode = homeNode;
            ack.dstNode = _nodeId;
            ack.epoch = epochVal;
            ack.reqId = reqIdVal;
            ack.accepted = false;  // deferred: not yet ready
            _lastUpgradeAck = ack;

            PendingUpgradeTxn txn;
            txn.valid = true;
            txn.linePa = line_pa;
            txn.homeNode = homeNode;
            txn.sourceSocket = sourceSocket;
            txn.epoch = epochVal;
            txn.reqId = reqIdVal;
            txn.startTick = upgradeStartTick;
            txn.acceptedPending = true;
            _pendingUpgradeTxns[line_pa] = txn;
        } else {
            // No other sharers — immediate Ack(true)
            OuterUpgradeAck ack;
            ack.linePa = homePa;
            ack.homeNode = homeNode;
            ack.dstNode = _nodeId;
            ack.epoch = epochVal;
            ack.reqId = reqIdVal;
            ack.accepted = true;  // immediate: Ack(true) ready now
            _lastUpgradeAck = ack;

            if (put != _pendingUpgradeTxns.end())
                put->second.valid = false;

            DPRINTF(RubyEP,
                    "EPBackend node_id=%d: upgrade accepted immediate "
                    "PA=0x%lx epoch=%lu reqId=%lu (no other sharers)\n",
                    _nodeId, line_pa, epochVal, reqIdVal);
        }
    } else {
        OuterUpgradeAck ack;
        ack.linePa = homePa;
        ack.homeNode = homeNode;
        ack.dstNode = _nodeId;
        ack.epoch = epochVal;
        ack.reqId = reqIdVal;
        ack.accepted = false;
        _lastUpgradeAck = ack;
    }

    return accepted;
}

bool
EPBackend::sendUpgradeDone(uint64_t line_pa, int homeNode, int sourceSocket,
                            uint64_t epoch, uint64_t reqId)
{
    DPRINTF(RubyEP,
            "EPBackend node_id=%d: sendUpgradeDone "
            "PA=0x%lx homeNode=%d epoch=%lu reqId=%lu\n",
            _nodeId, line_pa, homeNode, epoch, reqId);

    uint64_t offset = _addrMap.dsmOffset(line_pa);
    int homeSocket = _addrMap.homeSocket(_nodeId, line_pa);
    if (homeSocket < 0) homeSocket = 0;
    uint64_t homePa = _addrMap.buildDsmPA(homeNode, homeNode, offset, homeSocket);

    UBAdapter *adapter = getUBAdapter(sourceSocket);
    if (!adapter) {
        fatal("EPBackend node_id=%d: UBAdapter required for upgrade done "
              "PA=0x%lx homeNode=%d sourceSocket=%d\n",
              _nodeId, line_pa, homeNode, sourceSocket);
    }

    OuterUpgradeDone doneMsg;
    doneMsg.linePa = homePa;
    doneMsg.srcNode = _nodeId;
    doneMsg.homeNode = homeNode;
    doneMsg.epoch = epoch;
    doneMsg.reqId = reqId;
    _lastUpgradeDone = doneMsg;

    int doneRet = adapter->sendUpgradeDoneReq(
        homePa, _nodeId, epoch, reqId, homeNode, homeSocket);
    bool donePending = (doneRet == -2);
    bool accepted = (doneRet > 0);
    if (donePending) {
        DPRINTF(RubyEP,
                     "[EP-UPGDONE-PENDING] node=%d pa=0x%lx home=%d epoch=%lu reqId=%lu\n",
                     _nodeId, homePa, homeNode, epoch, reqId);
    }

    OuterUpgradeDoneAck doneAck;
    doneAck.linePa = homePa;
    doneAck.homeNode = homeNode;
    doneAck.dstNode = _nodeId;
    doneAck.epoch = epoch;
    doneAck.reqId = reqId;
    doneAck.accepted = accepted;
    _lastUpgradeDoneAck = doneAck;

    return accepted;
}

// ---- v4: Clear / ClearAck (§3.5) ----

    int
EPBackend::sendClear(uint64_t line_pa, int homeNode,
                     uint64_t epoch, uint64_t reqId, int sourceAdapter)
{
    auto txnIt = _pendingGrantTxns.find(line_pa);
    const bool firstClearSend =
        txnIt == _pendingGrantTxns.end() || !txnIt->second.valid ||
        !txnIt->second.clearSendLogged;
    if (firstClearSend) {
        DPRINTF(RubyEP,
                "[CLEAR-SEND] node=%d pa=0x%lx homeNode=%d epoch=%lu reqId=%lu\n",
                _nodeId, line_pa, homeNode, epoch, reqId);
        if (txnIt != _pendingGrantTxns.end() && txnIt->second.valid)
            txnIt->second.clearSendLogged = true;
    }
    DPRINTF(RubyEP,
            "EPBackend node_id=%d: sendClear "
            "PA=0x%lx homeNode=%d epoch=%lu reqId=%lu\n",
            _nodeId, line_pa, homeNode, epoch, reqId);

    // upgrade_invalidate_fix D5: prefer PendingGrantTxn.baseEpoch
    uint64_t clearEpoch = epoch;
    bool foundPendingGrantTxn =
        (txnIt != _pendingGrantTxns.end() && txnIt->second.valid);
    if (txnIt != _pendingGrantTxns.end() && txnIt->second.valid) {
        clearEpoch = txnIt->second.baseEpoch;
        // Do NOT invalidate here. The grant/clear handshake is asynchronous:
        // the first sendClear typically returns -2 (ClearResp not yet here) and
        // the line must be retried. Consuming the txn on first use let the line
        // leave R_WAIT_GRANT, get a new reqId on retry, and never match the
        // cached ClearResp. We invalidate below only once the clear is accepted.
    }

    DPRINTF(RubyEP, "[DEBUG-TC5-CLEAR-TRACE] sendClear node=%d linePA=0x%lx homeNode=%d "
            "callerEpoch=%lu clearEpoch=%lu reqId=%lu pendingTxnHit=%d\n",
            _nodeId, line_pa, homeNode, epoch, clearEpoch, reqId,
            foundPendingGrantTxn);

    OuterClearMsg clearMsg;
    clearMsg.linePa = line_pa;
    clearMsg.srcNode = _nodeId;
    clearMsg.homeNode = homeNode;
    clearMsg.epoch = clearEpoch;
    clearMsg.reqId = reqId;
    clearMsg.reason = ClearReason::GrantHandshake;
    _lastClearMsg = clearMsg;

    UBAdapter *adapter = getUBAdapter(sourceAdapter);
    if (!adapter) {
        fatal("EPBackend node_id=%d: UBAdapter required for clear "
              "PA=0x%lx homeNode=%d sourceAdapter=%d\n",
              _nodeId, line_pa, homeNode, sourceAdapter);
    }
    // line_pa here is the home PA (socket-encoded); derive its home socket so
    // the ClearReq routes to the home plane's ubio (matching the original
    // grant). Hardcoding 0 sent cross-socket clears to the wrong plane, so the
    // grant handshake never completed and the requester deadlocked.
    int clearHomeSocket = _addrMap.homeSocket(homeNode, line_pa);
    if (clearHomeSocket < 0) clearHomeSocket = 0;
    int clearRet = adapter->sendClearReq(
        line_pa, _nodeId, clearEpoch, reqId, homeNode, clearHomeSocket);
    bool accepted = (clearRet > 0);  // -2=pending, -1=error, 0=rejected, 1=accepted

    // Consume the pending grant txn only once the clear is actually accepted,
    // so retries while it is still pending (clearRet==-2) keep matching reqId.
    if (accepted && txnIt != _pendingGrantTxns.end() && txnIt->second.valid) {
        txnIt->second.valid = false;
    }

    DPRINTF(RubyEP, "[DEBUG-TC5-CLEAR-TRACE] sendClearResult node=%d linePA=0x%lx homeNode=%d "
            "clearEpoch=%lu reqId=%lu accepted=%d\n",
            _nodeId, line_pa, homeNode, clearEpoch, reqId, accepted);

    OuterClearAckMsg ack;
    ack.linePa = line_pa;
    ack.homeNode = homeNode;
    ack.dstNode = _nodeId;
    ack.epoch = epoch;
    ack.reqId = reqId;
    ack.accepted = accepted;
    _lastClearAckMsg = ack;

    return clearRet;
}

// ---- upgrade_invalidate_fix: upgrade ack callback ----

void
EPBackend::notifyUpgradeAckReady(uint64_t linePa)
{
    // Called by home UBCC when all invalidation acks for an upgrade
    // have been received. Triggers the deferred receiveUpgradeAck()
    // on the local EPRNFController so that SnpResp_I can be sent to HN-F.
    if (_epRnfCtrl) {
        uint64_t callbackPa = linePa;
        // receiveUpgradeAck() tracks UpgradePending by requester-local PA,
        // while home UBCC notifies us with the home-view PA. Translate back
        // to the requester's local PA so deferred SnpResp_I / UpgradeDone can
        // find the pending context for cross-node upgrades.
        int homeNode = _lastUpgradeAck.homeNode;
        if (homeNode >= 0) {
            uint64_t offset = _addrMap.dsmOffset(linePa);
            int homeSocket = _addrMap.homeSocket(homeNode, linePa);
            if (homeSocket < 0) homeSocket = 0;
            callbackPa = _addrMap.buildDsmPA(_nodeId, homeNode, offset,
                                             homeSocket);
            _lastUpgradeAck.accepted = true;
            clearPendingUpgradeTxn(callbackPa);
        }
        DPRINTF(RubyEP,
                "EPBackend node_id=%d: notifyUpgradeAckReady PA=0x%lx "
                "localPA=0x%lx — triggering deferred receiveUpgradeAck\n",
                _nodeId, linePa, callbackPa);
        _epRnfCtrl->receiveUpgradeAck(callbackPa);
    } else {
        warn("EPBackend node_id=%d: notifyUpgradeAckReady PA=0x%lx "
             "but no EPRNFController registered\n",
             _nodeId, linePa);
    }
}

void
EPBackend::clearPendingUpgradeTxn(uint64_t linePa)
{
    auto it = _pendingUpgradeTxns.find(linePa);
    if (it != _pendingUpgradeTxns.end())
        it->second.valid = false;
}

void
EPBackend::sendSnpRespIForRejected(uint64_t linePa, uint64_t hnfDestRaw)
{
    if (_epRnfCtrl) {
        MachineID hnfDest;
        hnfDest.type = (MachineType)(hnfDestRaw >> 24);
        hnfDest.num = (NodeID)(hnfDestRaw & 0xFFFFFF);
        // staleMark=true: abandon path — tells local HN-F this CleanUnique must
        // complete as stale (Comp_UC stale=1), so the L2 downgrades to ReadUnique.
        _epRnfCtrl->sendSnpRespI(linePa, hnfDest, true);
    }
}

void
EPBackend::clearCachedUpgradeResp(uint64_t linePa, int sourceSocket)
{
    // Clear any rejected UpgradeResp from the UBAdapter's ready-response cache
    // so the next upgrade attempt sends a fresh UpgradeReq instead of hitting
    // the stale rejected response.
    UBAdapter *adapter = getUBAdapter(sourceSocket);
    fatal_if(!adapter,
             "EPBackend node_id=%d: missing upgrade response adapter socket=%d "
             "PA=0x%lx", _nodeId, sourceSocket, linePa);
    adapter->clearReadyResponsesForLine(
        linePa, CoherenceMessageType::UpgradeResp);
}

void
EPBackend::flushDeferredInvalidation(uint64_t linePa)
{
    // Called after a held snoop has been resolved (SnpResp_I sent, local copy
    // invalidated). Process any InvalidateReq that was deferred because it
    // arrived while the snoop was held. Since the SnpResp_I already
    // invalidated the local copy, we can ack directly without startCleanUnique.
    auto it = _deferredInvalidationReqs.find(linePa);
    if (it == _deferredInvalidationReqs.end())
        return;
    OuterInvalidateMsg invMsg = it->second;
    _deferredInvalidationReqs.erase(it);

    // TC16 dual-upgrade race LOSER: if the held upgrade for this line was
    // REJECTED by home, the deferred InvalidateReq must drive the stale-abandon
    // path (release the held snoop with SnpResp_I(stale=1) so the local HN-F
    // completes the CleanUnique as stale and the L2 downgrades to ReadUnique),
    // NOT a bare ack. A bare ack would leave the held CleanUnique parked at the
    // HN-F forever (Sequencer deadlock).
    if (_epRnfCtrl && _epRnfCtrl->isHeldUpgradeRejected(linePa)) {
        DPRINTF(RubyEP,
                "EPBackend node_id=%d: flushing deferred InvalidateReq PA=0x%lx "
                "— held upgrade rejected, abandon via stale SnpResp_I + ack\n",
                _nodeId, invMsg.linePa);
        MachineID hnfDest = _epRnfCtrl->getHeldUpgradeHnfDest(linePa);
        uint64_t hnfRaw = ((uint64_t)hnfDest.type << 24) | hnfDest.num;
        _epRnfCtrl->clearHeldUpgrade(linePa);
        sendSnpRespIForRejected(linePa, hnfRaw);  // stale=true
        OuterInvalidationAck ackR;
        ackR.linePa = invMsg.linePa;
        ackR.ackNode = _nodeId;
        ackR.homeNode = invMsg.homeNode;
        ackR.sourceSocket = invMsg.sourceSocket;
        ackR.epoch = invMsg.epoch;
        ackR.reqId = invMsg.reqId;
        sendInvalidationAck(ackR);
        return;
    }

    DPRINTF(RubyEP,
            "EPBackend node_id=%d: flushing deferred InvalidateReq "
            "PA=0x%lx home=%d — direct ack (copy already invalidated)\n",
            _nodeId, invMsg.linePa, invMsg.homeNode);

    OuterInvalidationAck ack;
    ack.linePa = invMsg.linePa;
    ack.ackNode = _nodeId;
    ack.homeNode = invMsg.homeNode;
    ack.sourceSocket = invMsg.sourceSocket;
    ack.epoch = invMsg.epoch;
    ack.reqId = invMsg.reqId;
    sendInvalidationAck(ack);
}

void
EPBackend::onUpgradeRespArrived(uint64_t reqId)
{
    // Event-driven completion of a held SnpCleanInvalid-upgrade. Called when an
    // OuterUpgradeResp arrives on the async Port path (UBAdapter). Without this,
    // a no-other-sharers upgrade (which sends NO UpgradeAckNotify) would have to
    // wait for the snoop to be re-issued to pull the cached UpgradeResp — i.e.
    // the busy-wait livelock (TC16/25/53). Instead we proactively drive the
    // held upgrade to completion as soon as its response is available.
    if (!_epRnfCtrl)
        return;

    for (auto &kv : _pendingUpgradeTxns) {
        if (kv.second.valid && kv.second.reqId == reqId) {
            DPRINTF(RubyEP,
                    "EPBackend node_id=%d: onUpgradeRespArrived reqId=%lu "
                    "localPA=0x%lx — completing held upgrade\n",
                    _nodeId, reqId, kv.first);
            _epRnfCtrl->completeHeldUpgrade(kv.first);
            return;
        }
    }
}

// ---- v4-dual-socket: sendHomeWritebackNotify ----

void
EPBackend::sendHomeWritebackNotify(uint64_t homePa, int homeSocket)
{
    DPRINTF(RubyEP, "[EP-HOME-WB-NOTIFY] node=%d pa=0x%lx homeSocket=%d\n",
            _nodeId, homePa, homeSocket);

    // Determine homeNode from PA
    int homeNode = _addrMap.homeNode(_nodeId, homePa);
    if (homeNode < 0) {
        // Try cross-node
        homeNode = homeNodeCrossNode(homePa);
    }
    if (homeNode < 0) {
        warn("EPBackend node_id=%d: sendHomeWritebackNotify: cannot determine homeNode for PA=0x%lx\n",
             _nodeId, homePa);
        return;
    }

    // Use the adapter for homeSocket (or fall back to slot 0)
    UBAdapter *adapter = getUBAdapter(homeSocket);
    if (!adapter) {
        adapter = getUBAdapter(0);
    }
    if (!adapter) {
        warn("EPBackend node_id=%d: sendHomeWritebackNotify: no adapter for PA=0x%lx\n",
             _nodeId, homePa);
        return;
    }

    // Get current epoch from UBCC (for stale check at UBCC)
    uint64_t epochVal = 0;
    {
        uint64_t qEpoch = 0;
        int qOwnerNode = -1;
        bool qFound = false;
        UBAdapter *na = getUBAdapter(homeSocket);
        if (!na) na = getUBAdapter(0);
        if (na) {
            int qRet = na->sendQueryLineMetaReq(homePa, homeNode, homeSocket,
                                                qEpoch, qOwnerNode, qFound);
            if (qRet == -2) {
                DPRINTF(RubyEP,
                             "[EP-HWB-QLM-PENDING] node=%d pa=0x%lx home=%d socket=%d\n",
                             _nodeId, homePa, homeNode, homeSocket);
            }
            if (qFound) epochVal = qEpoch;
        }
    }

    adapter->sendHomeWritebackNotify(homePa, epochVal, homeNode, homeSocket);
}

// ---- v4-dual-socket: handleQueryLineMetaResp ----

void
EPBackend::handleQueryLineMetaResp(const CoherenceMessage &msg)
{
    // Called when UBAdapter receives a QueryLineMetaResp from the router.
    // Phase 2 async: the response is also stored in _readyResponses keyed by
    // reqId, so EPSNFController can look it up in processPendingWritebacks()
    // without blocking.
    if (_verboseLog) {
    DPRINTF(RubyEP, "[EP-QLM-RESP] node=%d pa=0x%lx found=%d epoch=%lu ownerNode=%d reqId=%lu\n",
            _nodeId, msg.h.homeLinePa,
            msg.b.queryLineMetaResp.found,
            msg.b.queryLineMetaResp.epoch,
            msg.b.queryLineMetaResp.ownerNode,
            msg.h.reqId);
    }
    // If found=false or owner/epoch inconsistency, do NOT silently discard
    // dirty data — the caller (processPendingWritebacks) will fabricate a
    // best-effort epoch rather than dropping the line. See handleWriteback.
}

bool
EPBackend::submitOuterAtomic(uint64_t localPa,int sourceSocket,UBAtomicReqBody desc,
                              std::function<void(const UBAtomicRespBody&)> completion,
                              const cc::order::Stamp &order)
{
    const uint64_t line=localPa & ~63ULL;
    int view=_nodeId;
    if(!_addrMap.isDsm(view,line)) view=_addrMap.srcNodeId(line);
    if(view<0 || view>=_addrMap.numNodes() || !_addrMap.isDsm(view,line)) return false;
    const int home=_addrMap.homeNode(view,line);
    const int socket=_addrMap.homeSocket(view,line);
    const auto homePa=_addrMap.buildDsmPA(home,home,_addrMap.dsmOffset(line),socket);
    auto *adapter=getUBAdapter(sourceSocket);
    desc.offset=localPa & 63;
    return adapter && adapter->sendAtomicReq(line,homePa,home,socket,desc,
        [this,line,completion,order,desc](const UBAtomicRespBody &result) {
            // No installation and no local RMW: only the old register value returns.
            _requesterLines.erase(line);
            for(int s=0;s<_numSockets;++s) _haRequesterLines.erase({s,line});
            if (order.seq) {
                const auto effective = desc.op == AtomicOp::CompareExchange &&
                    !result.success ? desc.failureOrder : desc.order;
                refineOuterAtomic(order.stream, order.seq, result.didWrite,
                    effective == AtomicOrder::Acquire || effective == AtomicOrder::AcqRel ||
                        effective == AtomicOrder::SeqCst,
                    effective == AtomicOrder::Release || effective == AtomicOrder::AcqRel ||
                        effective == AtomicOrder::SeqCst);
            }
            completion(result);
            if (order.seq) notifyOuterAccessPublished(order.stream, order.seq);
        }, order);
}

void EPBackend::traceLLSCControl(const char *kind, uint64_t reqId, Addr homePa,
    Addr localPa, int socket, bool hadCopy, bool done)
{
    const char *enabled=std::getenv("EP_SE_PRIMITIVES");
    if(!enabled || std::string(enabled)!="1" || (localPa & 0x7ffffff)!=0x40000) return;
    const auto key=std::make_tuple(std::string(kind),reqId,homePa);
    if(!done && _llscControls.count(key)) return;
    if(!done) _llscControls.emplace(key,LLSCControlDebug{curTick(),hadCopy,localPa,socket});
    auto i=_llscControls.find(key);
    if(i==_llscControls.end()) return;
    for(auto *seq:_atomicSequencers) seq->traceLLSCControl(localPa,homePa,kind,reqId,
        _addrMap.srcNodeId(homePa),socket,hadCopy,i->second.begin,done ? curTick():0);
    if(done) _llscControls.erase(i);
}

void EPBackend::registerAtomicSequencer(Sequencer *seq)
{
    if(std::find(_atomicSequencers.begin(),_atomicSequencers.end(),seq)==_atomicSequencers.end())
        _atomicSequencers.push_back(seq);
}

void EPBackend::releaseOuterReservation(uint64_t localPa,int sourceSocket,
    UBReservationReleaseBody release, std::function<void()> completion)
{
    const uint64_t line=localPa & ~63ULL;
    int view=_nodeId;
    if(!_addrMap.isDsm(view,line)) view=_addrMap.srcNodeId(line);
    if(view<0 || view>=_addrMap.numNodes() || !_addrMap.isDsm(view,line)) {
        if (completion) completion();
        return;
    }
    const int home=_addrMap.homeNode(view,line), socket=_addrMap.homeSocket(view,line);
    const auto homePa=_addrMap.buildDsmPA(home,home,_addrMap.dsmOffset(line),socket);
    auto *adapter = getUBAdapter(sourceSocket);
    fatal_if(!adapter, "Reservation release has no source adapter");
    adapter->releaseReservation(line,homePa,home,socket,release,
                                 std::move(completion));
}

bool
EPBackend::outerOrderCanAccept(const cc::order::Access &a) const
{
    for (auto *adapter : _ubAdapters)
        if (adapter && adapter->orderInjectionPending()) return false;
    if (!_outerOrderEnabled) return true;
    for (const auto &s : _outerOrder.streams())
        if (s.first.session == a.stream.session && s.first.cpu == a.stream.cpu &&
            s.first.context == a.stream.context &&
            s.first.generation < a.stream.generation && !outerOrderDrained(s.first))
            return false;
    if (!outerArchStoreCanAccept(a)) {
        ++_storeQueueRejected;
        if (cc::testonly::enabled() && (_orderInjectionArgument & 0x100) &&
            injectionAccess(a) && (a.address & 0x7ffffc0ULL) == 0x280000)
            _queueCapacityRejected = true;
        if (_archRejected.size() < _storeQueueTotalCapacity)
            _archRejected.insert({a.stream, a.seq, a.address});
        return false;
    }
    const auto &streams = _outerOrder.streams();
    if (!streams.count(a.stream)) {
        for (const auto &s : streams)
            if (s.first.session == a.stream.session && s.first.cpu == a.stream.cpu &&
                s.first.context == a.stream.context &&
                s.first.generation < a.stream.generation && outerOrderDrained(s.first))
                return a.seq <= 1;
    }
    return _outerOrder.canAccept(normalizeOuterAccess(a));
}

bool
EPBackend::outerArchStoreCanAccept(const cc::order::Access &a) const
{
    if (!a.store || a.seq) return true;
    const int home = isDsmAddrCrossNode(a.address) ? homeNodeCrossNode(a.address) : _nodeId;
    int socket = _addrMap.homeSocket(_nodeId, a.address);
    if (socket < 0) socket = 0;
    const auto line = isDsmAddrCrossNode(a.address) ?
        _addrMap.dsmOffset(a.address) & ~63ULL : a.address & ~63ULL;
    const auto q = _archStoreQueues.find({home, socket, line});
    return _archStoreDepth < _storeQueueTotalCapacity &&
        (q == _archStoreQueues.end() || q->second.size() < _storeQueueCapacity);
}

int
EPBackend::armTestOnlyOrderDelivery(int context, int cpu, uint64_t round,
                                   uint64_t observer)
{
    // TEST-ONLY primitive: correctness tests only; MUST NOT be used by
    // production application workloads. Also gate here, not just at the SVC.
    if (!cc::testonly::enabled()) return -95;
    const char *tc = std::getenv("EP_ORDER_TC");
    if (!tc || std::string(tc) != "260") return -95;
    for (const auto &instance : _backendInstances) {
        auto *b = instance.second;
        if (!b->_outerOrderEnabled || !b->_orderObservations ||
            !b->_injectionActive || b->_injectionFailed ||
            b->_orderInjectionRound != round || b->_orderInjectionArgument > 4 ||
            b->_injectionStream.cpu != uint32_t(cpu) ||
            b->_injectionStream.context != uint32_t(context)) continue;
        if (observer >= uint64_t(b->_addrMap.numNodes() * 4) ||
            observer == uint64_t(b->_nodeId * 4 + cpu)) return -22;
        if (!b->_testDelivery) b->_testDelivery = cc::testonly::mapDelivery(
            std::getenv("E2E_IPC_DIR"), b->_orderSession, b->_addrMap.numNodes());
        if (!b->_testDelivery) return -95;
        auto &d = b->_testDelivery[b->_nodeId * 4 + cpu];
        cc::testonly::store(d.epoch, 0);
        d = cc::testonly::Delivery{};
        cc::testonly::store(d.observer, observer);
        cc::testonly::store(d.epoch, b->_injectionEpoch);
        inform("[ORDER-DELIVERY] phase=ARM testOnly=1 epoch=%lu observer=%lu round=%lu tick=%lu\n",
               b->_injectionEpoch, observer, round, curTick());
        return 0;
    }
    return -95;
}

bool
EPBackend::testOnlyOrderDeliveryArmed(int context, int cpu)
{
    if (!cc::testonly::enabled()) return false;
    for (const auto &instance : _backendInstances) {
        const auto *b = instance.second;
        if (b->_testDelivery && b->_injectionActive &&
            b->_injectionStream.context == uint32_t(context) &&
            b->_injectionStream.cpu == uint32_t(cpu) &&
            cc::testonly::load(b->_testDelivery[b->_nodeId * 4 + cpu].epoch) == b->_injectionEpoch)
            return true;
    }
    return false;
}

bool
EPBackend::testOnlyAsyncClear(const cc::order::Child &child) const
{
    if (!cc::testonly::enabled() || !_testDelivery || !_injectionActive ||
        (_orderInjectionArgument != 3 && _orderInjectionArgument != 4)) return false;
    const auto i = _orderChildren.find(child);
    if (i == _orderChildren.end()) return false;
    const auto *e = _outerOrder.find(i->second.stream, i->second.seq);
    return e && e->access.load && !e->access.acquire && injectionAccess(e->access) &&
        cc::testonly::load(_testDelivery[_nodeId * 4 + i->second.stream.cpu].epoch) == _injectionEpoch;
}

void
EPBackend::finishTestOnlyAsyncClear(const CoherenceMessage &request)
{
    if (!cc::testonly::enabled() || !_testDelivery) return;
    const auto &h = request.h;
    auto i = _pendingGrantTxns.find(h.homeLinePa);
    if (i == _pendingGrantTxns.end()) return; // terminal receipt, not another owner
    const auto &txn = i->second;
    fatal_if(!txn.valid || !txn.testOnlyAsync || txn.reqId != h.reqId ||
        txn.linePa != h.homeLinePa || txn.baseEpoch != h.epoch ||
        txn.homeNode != h.dstNode || txn.sourceAdapter != h.srcSocket ||
        h.srcNode != _nodeId || h.homeNode != h.dstNode || h.homeSocket != h.dstSocket ||
        _addrMap.homeSocket(_nodeId, txn.localLinePa) != h.dstSocket ||
        !cc::order::sameStamp(txn.asyncOrder, h.order),
        "TEST-ONLY async Clear cleanup lacks exact registered ownership");
    const auto localPa = i->second.localLinePa;
    _pendingGrantTxns.erase(i);
    if (_epRnfCtrl) {
        _epRnfCtrl->setOuterTxnPending(localPa, false);
        _epRnfCtrl->signalOuterTxnComplete(localPa);
    }
}

bool
EPBackend::testDeliveryHold(const cc::order::Stream &s, uint64_t seq)
{
    if (!cc::testonly::enabled() || !_testDelivery) return false;
    auto &d = _testDelivery[_nodeId * 4 + s.cpu];
    if (cc::testonly::load(d.epoch) != _injectionEpoch) return false;
    // Host scheduling speed is not protocol failure evidence. The watchdog
    // owns liveness; release needs the actual cut and observer completion.
    cc::testonly::store(d.arrived, 1);
    auto &start = _testPublicationStart[{s, seq}];
    const auto observer = cc::testonly::load(d.observer);
    const auto count = __atomic_load_n(&_orderObservations[observer * 2 + 1], __ATOMIC_ACQUIRE);
    if (!cc::testonly::ready(d, _injectionEpoch, s.generation, seq, curTick(), start, count)) {
        auto *event = new EventFunctionWrapper([this, s, seq] {
            notifyOuterAccessPublished(s, seq);
        }, "TEST-ONLY publication delivery rendezvous", true);
        schedule(event, curTick() + 100000);
        return true;
    }
    cc::testonly::store(d.targetGeneration, s.generation);
    cc::testonly::store(d.targetSeq, seq);
    cc::testonly::store(d.delay, curTick() - start);
    cc::testonly::store(d.released, 1);
    cc::testonly::store(d.consumed, 1);
    return false;
}

int
EPBackend::armOuterOrderInjection(int context, int cpu, uint64_t round,
                                  uint64_t argument)
{
    for (const auto &instance : _backendInstances) {
        auto *backend = instance.second;
        if (!backend->_outerOrderEnabled) continue;
        const cc::order::Stream *stream = nullptr;
        for (const auto &s : backend->_outerOrder.streams()) {
            if (s.first.context == static_cast<uint32_t>(context) &&
                s.first.cpu == static_cast<uint32_t>(cpu) &&
                (!stream || s.first.generation > stream->generation)) stream = &s.first;
        }
        if (!stream) continue;
        for (auto *adapter : backend->_ubAdapters)
            if (adapter && adapter->orderInjectionPending()) return -16; // EBUSY
        const bool queue = argument & 0x100;
        if ((!queue && (argument < 1 || argument > 4)) ||
            (queue && ((argument & ~0x133ULL) || ((argument >> 4) & 3) > 2 ||
                       (argument & 3) == 3))) return -22;
        if (queue && (backend->_storeQueueDepth || backend->_archStoreDepth)) return -16;
        auto *adapter = backend->getUBAdapter(0);
        if (!adapter) return -95;
        if (queue) {
            if (!cc::testonly::enabled()) return -95;
            fatal_if(backend->_heldStoreDelivery.deliver || !backend->_storeDataArrivals.empty() ||
                     !backend->_queueAckPublications.empty(),
                     "TEST-ONLY data ingress not drained");
            if (backend->_orderInjectionArgument & 0x100)
                backend->printOuterQueueSummary();
            backend->_storeQueueCapacity = argument & 3 ? argument & 3 : 64;
            backend->_storeQueueHighWater = backend->_storeQueueDepth;
            backend->_archStoreHighWater = 0;
            backend->_storeQueueRejected = 0;
            backend->_queueCapacityRejected = false;
            backend->_storeQueueRetried = 0;
            backend->_queueDataReordered = backend->_queueAckLost =
                backend->_queueAckDuplicated = 0;
            backend->_queueLateClearTicks = 0;
            backend->_queueIndependentProgress = 0;
            backend->_archRejected.clear();
            backend->_orderDataDelaysRemaining = 1;
            backend->_orderPublicationDelaysRemaining = 1;
        }
        backend->_orderInjectionRound = round;
        backend->_orderInjectionArgument = argument;
        backend->_injectionStream = *stream;
        backend->_injectionEpoch = ((argument & 0x1ff) << 32) | (round + 1);
        backend->_injectionActive = true;
        backend->_injectionFailed = false;
        adapter->setFenceFailure([backend] { backend->_injectionFailed = true; });
        UBOuterFenceReqBody body;
        body.fence.stream = *stream; body.fence.cut = round;
        body.acceptedCount = argument;
        body.retireThrough = backend->_injectionEpoch;
        std::set<std::pair<int, int>> targets;
        // The TC contract fixes the immediately following measured addresses;
        // arm only their actual Home planes, not every configured node.
        const char *variant = std::getenv("EP_ORDER_VARIANT");
        const bool localIsh = !backend->_wideIsh && variant &&
            (std::string(variant) == "dmb-ish" || std::string(variant) == "dsb-ish");
        const char *seedText = std::getenv("EP_ORDER_SEED");
        const uint64_t seed = seedText ? std::strtoull(seedText, nullptr, 0) : 101;
        const int home = localIsh ? backend->_nodeId :
            (seed + round) % backend->_addrMap.numNodes();
        if (!queue && argument != 1) {
            targets.insert({home, 0});
            if (argument == 3 || argument == 4) {
                targets.clear();
                targets.insert({localIsh ? backend->_nodeId :
                    (home + 1) % backend->_addrMap.numNodes(),
                    localIsh ? backend->_numSockets - 1 : 0});
            }
        }
        // Queue profiles are injected at EP itself for local hits. Home wire
        // profiles are configured only when a real downstream request exists;
        // no unused Home injection is fabricated for a silent cache hit.
        backend->_injectionHomes = targets;
        for (const auto &target : targets)
            if (!adapter->sendOuterFence(target.first, target.second, body, {}, true))
                return -16;
        inform("[ORDER-INJECT] phase=ARM session=%lu node=%d cpu=%d context=%d "
               "contextGeneration=%lu round=%lu argument=%lu capacity=%lu "
               "eventSeq=%lu tick=%lu\n", stream->session, backend->_nodeId,
               cpu, context, stream->generation, round, argument,
               backend->_storeQueueCapacity, ++backend->_orderEventSeq, curTick());
        return 0;
    }
    return -95; // no actual endpoint/stream => EOPNOTSUPP, never fake success.
}

Tick
EPBackend::outerStoreDataReady(const cc::order::Stamp &order, uint64_t commitId)
{
    if (!_orderDataDelaysRemaining || !order.seq) return curTick();
    --_orderDataDelaysRemaining;
    const Tick delay = 2000000;
    inform("[ORDER-INJECT] phase=DATA_DELAY session=%lu node=%d cpu=%u "
           "contextGeneration=%lu orderSeq=%lu commitId=%lu round=%lu "
           "argument=%lu delayTicks=%lu eventSeq=%lu tick=%lu\n",
           order.stream.session, _nodeId, order.stream.cpu,
           order.stream.generation, order.seq, commitId, _orderInjectionRound,
           _orderInjectionArgument, delay, ++_orderEventSeq, curTick());
    return curTick() + delay;
}

void
EPBackend::receiveOuterStoreData(const cc::order::Stream &s, uint64_t seq,
                                 uint64_t address, std::vector<uint8_t> payload,
                                 std::function<void(const std::vector<uint8_t>&)> deliver)
{
    const auto *entry = _outerOrder.find(s, seq);
    const auto stamp = entry ? injectionStamp(cc::order::stamp(entry->access)) : cc::order::Stamp{};
    const bool selected = cc::testonly::enabled() && entry &&
        (_orderInjectionArgument & 0x100) && injectionAccess(entry->access) &&
        (address & 0x7ffffc0ULL) == 0x280000 && _storeQueueCapacity >= 2 &&
        ((_orderInjectionArgument >> 4) & 3) == 1;
    if (selected && _orderDataDelaysRemaining && !_heldStoreDelivery.deliver) {
        --_orderDataDelaysRemaining;
        _heldStoreData = stamp;
        _heldStoreAddress = address;
        _heldStoreEpoch = _injectionEpoch;
        _heldStoreDelivery = {std::move(payload), std::move(deliver)};
        return;
    }
    fatal_if(!_storeDataArrivals.emplace(ArchStoreId{s, seq},
        StoreDataArrival{std::move(payload), std::move(deliver)}).second,
        "Duplicate store data ingress identity");
    traceOuterQueue("DATA", stamp, seq, address, 0);
    if (selected && _heldStoreDelivery.deliver) {
        fatal_if(!(s == _heldStoreData.stream) || seq <= _heldStoreData.seq ||
            address != _heldStoreAddress || _heldStoreEpoch != _injectionEpoch,
            "TEST-ONLY store payload reorder identity mismatch");
        // Both payloads have actually arrived at the store ingress. Deliver the
        // later one first into its receive slot, then the held earlier payload.
        // Dispatch to the cache in architectural order; never reverse APPLY.
        const ArchStoreId firstId{_heldStoreData.stream, _heldStoreData.seq};
        fatal_if(!_storeDataArrivals.emplace(firstId, std::move(_heldStoreDelivery)).second,
                 "Duplicate held store data identity");
        _heldStoreDelivery = {};
        traceOuterQueue("DATA", _heldStoreData, _heldStoreData.seq, address, 0);
        ++_queueDataReordered;
        auto first = std::move(_storeDataArrivals.at(firstId));
        _storeDataArrivals.erase(firstId);
        first.deliver(first.payload);
    }
    auto next = std::move(_storeDataArrivals.at({s, seq}));
    _storeDataArrivals.erase({s, seq});
    next.deliver(next.payload);
}

bool
EPBackend::testOnlyQueueAck(const cc::order::Stamp &stamp, uint64_t line) const
{
    const auto *entry = _outerOrder.find(stamp.stream, stamp.seq);
    return cc::testonly::enabled() && entry && entry->access.store &&
        (_orderInjectionArgument & 0x100) && ((_orderInjectionArgument >> 4) & 3) == 2 &&
        injectionAccess(entry->access) && cc::order::injectionEpoch(stamp) == _injectionEpoch &&
        (line & 0x7ffffc0ULL) == 0x280000 && !_queueAckLost;
}

void
EPBackend::noteTestOnlyQueueAck(const char *phase, const CoherenceMessage &req,
                               const cc::order::Stamp &parent, uint64_t delay)
{
    fatal_if(!cc::testonly::enabled(), "TEST-ONLY queue ACK gate is disabled");
    const auto arch = _archStoreCommitIds.find({parent.stream, parent.seq});
    const auto line = _archStoreLines.find({parent.stream, parent.seq});
    fatal_if(arch == _archStoreCommitIds.end() || line == _archStoreLines.end() ||
        cc::order::injectionEpoch(parent) != _injectionEpoch ||
        std::get<0>(line->second) != req.h.dstNode ||
        std::get<1>(line->second) != req.h.dstSocket ||
        std::get<2>(line->second) != (req.h.homeLinePa & 0x7ffffc0ULL),
        "TEST-ONLY queue ACK lost its live architectural parent");
    const std::string p(phase);
    if (p == "ACK_DROP") ++_queueAckLost;
    if (p == "ACK_DUPLICATE") ++_queueAckDuplicated;
    if (p == "LATE_CLEAR") _queueLateClearTicks = delay;
    inform("[ORDER-QUEUE] phase=%s session=%lu node=%d socket=%d cpu=%u context=%u contextGeneration=%lu "
           "orderSeq=%lu commitId=%lu reqId=%lu epoch=%lu home=%u:%u line=%lu stage=%s "
           "wireSession=%lu wireGeneration=%lu wireOrderSeq=%lu injectionEpoch=%lu "
           "delayTicks=%lu eventSeq=%lu tick=%lu\n", phase, parent.stream.session,
           _nodeId, std::get<1>(line->second), parent.stream.cpu, parent.stream.context,
           parent.stream.generation, parent.seq, arch->second, req.h.reqId, req.h.epoch,
           req.h.dstNode, req.h.dstSocket, std::get<2>(line->second), outerQueueStage().c_str(),
           req.h.order.stream.session, req.h.order.stream.generation, req.h.order.seq,
           _injectionEpoch, delay,
           ++_orderEventSeq, curTick());
}

cc::order::Access
EPBackend::normalizeOuterAccess(cc::order::Access a) const
{
    if (!_wideIsh && a.domain == cc::order::Domain::Outer &&
        (!isDsmAddrCrossNode(a.address) ||
         homeNodeCrossNode(a.address) == _nodeId))
        a.domain = cc::order::Domain::Inner;
    return a;
}

uint64_t
EPBackend::registerOuterAccess(cc::order::Access a)
{
    if (!_outerOrderEnabled) return a.seq ? a.seq : 1;
    if (a.seq) {
        const auto *existing = _outerOrder.find(a.stream, a.seq);
        return existing && _outerOrder.canAccept(normalizeOuterAccess(a)) ? a.seq : 0;
    }
    a = normalizeOuterAccess(a);
    if (!outerArchStoreCanAccept(a)) {
        noteStoreQueueBackpressure(a.address, 0); return 0;
    }
    std::vector<cc::order::Stream> old;
    for (const auto &s : _outerOrder.streams())
        if (s.first.session == a.stream.session && s.first.cpu == a.stream.cpu &&
            s.first.context == a.stream.context &&
            s.first.generation < a.stream.generation && outerOrderDrained(s.first))
            old.push_back(s.first);
    for (const auto &s : old) {
        fatal_if(!_outerOrder.retireStream(s), "Bounded generation retirement failed");
        _evidenceStreams.erase(s);
        _evidencePrelude.erase(s);
        _evidenceActive.erase(s);
        for (auto i = _orderRetirements.begin(); i != _orderRetirements.end(); )
            if (i->first.first == s) i = _orderRetirements.erase(i); else ++i;
    }
    const auto seq = _outerOrder.registerAccess(a);
    if (seq) {
        if (evidenceCandidate(a.stream) && !_evidenceStreams.count(a.stream)) {
            const auto sid = _nextEvidenceStream++;
            _evidenceStreams.emplace(a.stream, sid);
            _evidencePrelude[a.stream] = csprintf("[ORDER-STREAM] sid=%d:%lu session=%lu node=%d "
                "cpu=%u contextGeneration=%lu\n", _nodeId, sid, a.stream.session,
                _nodeId, a.stream.cpu, a.stream.generation);
        }
        if (_orderObservations && _observedAccesses.insert({a.stream, seq}).second)
            __atomic_add_fetch(&_orderObservations[(_nodeId * 4 + a.stream.cpu) * 2], 1, __ATOMIC_RELEASE);
        const bool retried = _archRejected.erase({a.stream, a.seq, a.address});
        if (retried) ++_storeQueueRetried;
        fatal_if(!_outerOrder.addChild(a.stream, seq, cc::order::Child{
            cc::order::ChildKind::Control, static_cast<uint16_t>(_nodeId),
            UINT16_MAX, 0, seq}), "Cannot reserve local publication child");
        const cc::order::Child child{cc::order::ChildKind::Control,
            static_cast<uint16_t>(_nodeId), UINT16_MAX, 0, seq};
        const bool localInjection = _orderInjectionArgument == 1 && injectionAccess(a) && a.store;
        if (localInjection) _injectedLocal.insert({a.stream, seq});
        orderEvidence(a.stream, seq, "[ORDER-OBLIGATION] phase=REGISTER childId=%s kind=%s",
            outerChildId(child).c_str(), localInjection ? "publication" : "local-publication");
        if (a.store && !a.seq) {
            const int home = isDsmAddrCrossNode(a.address) ? homeNodeCrossNode(a.address) : _nodeId;
            int socket = _addrMap.homeSocket(_nodeId, a.address);
            if (socket < 0) socket = 0;
            const auto line = isDsmAddrCrossNode(a.address) ?
                _addrMap.dsmOffset(a.address) & ~63ULL : a.address & ~63ULL;
            const ArchStoreLine key{home, socket, line};
            _archStoreQueues[key].push_back({a.stream, seq});
            _archStoreLines.emplace(ArchStoreId{a.stream, seq}, key);
            _archStoreCommitIds.emplace(ArchStoreId{a.stream, seq}, _nextArchStoreCommitId++);
            ++_archStoreDepth;
            _archStoreHighWater = std::max(_archStoreHighWater,
                                           _archStoreQueues[key].size());
            a.seq = seq;
            // Bind a real refused/retried demand to the eventual immutable
            // architectural identity, rather than emitting anonymous REJECTs.
            if (retried) {
                traceOuterQueue("REJECT", cc::order::stamp(a), seq, a.address, socket);
                traceOuterQueue("RETRY", cc::order::stamp(a), seq, a.address, socket);
            }
            traceOuterQueue("ADMIT", cc::order::stamp(a), seq, a.address, socket);
        }
        orderEvidence(a.stream, seq, "[OUTER-ORDER] event=accept");
    }
    return seq;
}

void
EPBackend::refineOuterAtomic(const cc::order::Stream &stream, uint64_t seq,
                              bool didWrite, bool acquire, bool release)
{
    if (!_outerOrderEnabled || !seq) return;
    fatal_if(!_outerOrder.refineAtomic(stream, seq, didWrite, acquire, release),
             "Atomic outcome refinement lost live identity");
    // Wire retries/ACK confirmation keep their original immutable stamp.
    // Only effective architectural outcome/filtering is refined in Tracker.
}

void
EPBackend::retireArchStores()
{
    for (auto q = _archStoreQueues.begin(); q != _archStoreQueues.end(); ) {
        while (!q->second.empty()) {
            const auto id = q->second.front();
            const auto *entry = _outerOrder.find(id.first, id.second);
            if (entry && !entry->complete()) break;
            if (!entry && !_outerOrder.retired(id.first, id.second)) break;
            cc::order::Stamp order; order.stream = id.first; order.seq = id.second;
            traceOuterQueue("COMPLETE", order, id.second, std::get<2>(q->first),
                             std::get<1>(q->first));
            // This is a terminal architectural store on the workload's
            // independent line, not a retry, tick or inferred peer progress.
            if ((_orderInjectionArgument & 0x100) && std::get<2>(q->first) == 0x281000)
                ++_queueIndependentProgress;
            _archStoreLines.erase(id); _archStoreCommitIds.erase(id);
            q->second.pop_front(); --_archStoreDepth;
        }
        if (q->second.empty()) q = _archStoreQueues.erase(q); else ++q;
    }
}

void
EPBackend::completeOuterAccess(const cc::order::Stream &s, uint64_t seq,
                                uint64_t localPa)
{
    if (!_outerOrderEnabled || !seq) return;
    const auto *entry = _outerOrder.find(s, seq);
    fatal_if(entry && (entry->access.address & ~63ULL) != (localPa & ~63ULL),
             "Outer order CPU completion address/identity mismatch");
    if (_orderObservations && _observedAccesses.erase({s, seq})) {
        __atomic_sub_fetch(&_orderObservations[(_nodeId * 4 + s.cpu) * 2], 1, __ATOMIC_RELEASE);
        __atomic_add_fetch(&_orderObservations[(_nodeId * 4 + s.cpu) * 2 + 1], 1, __ATOMIC_RELEASE);
    }
    fatal_if(!_outerOrder.markComplete(s, seq, false),
             "Outer order completion for unknown CPU identity seq=%lu", seq);
    orderEvidence(s, seq, "[OUTER-ORDER] event=cpu_return");
    serviceOuterOrder();
}

void
EPBackend::notifyOuterAccessPublished(const cc::order::Stream &stream, uint64_t seq)
{
    if (!_outerOrderEnabled || !seq) return;
    const auto *live = _outerOrder.find(stream, seq);
    if (!live || live->sealed) return; // terminal duplicate; no second retirement.
    // TEST-ONLY capacity hold: a fixed delay is too short on HA (each STR
    // performs a real permission handshake). Keep the first publication proof
    // until an actual successor has encountered the finite queue bound. CPU
    // data returns and independent-line traffic continue normally.
    if (cc::testonly::enabled() && (_orderInjectionArgument & 0x100) &&
        seq == _orderInjectedPublicationSeq &&
        _delayedLocalPublications.count({stream, seq}) && !_queueCapacityRejected) {
        auto *event = new EventFunctionWrapper([this, stream, seq] {
            notifyOuterAccessPublished(stream, seq);
        }, "TEST-ONLY wait for real queue backpressure", true);
        schedule(event, curTick() + 100000);
        return;
    }
    if (_queueAckPublications.count({stream, seq})) return;
    const auto parent = injectionStamp(cc::order::stamp(live->access));
    if (!_haEndpointEnabled && testOnlyQueueAck(parent, live->access.address)) {
        const auto line = _archStoreLines.find({stream, seq});
        fatal_if(line == _archStoreLines.end(), "TEST-ONLY cached ACK has no queue parent");
        const auto home = std::get<0>(line->second), socket = std::get<1>(line->second);
        const auto homePa = _addrMap.buildDsmPA(home, home, std::get<2>(line->second), socket);
        auto *adapter = getUBAdapter(0);
        if (adapter && adapter->replayTestOnlyQueueClear(parent, homePa, [this, stream, seq] {
                _queueAckPublications.erase({stream, seq});
                notifyOuterAccessPublished(stream, seq);
            })) {
            _queueAckPublications.insert({stream, seq});
            return;
        }
    }
    if (_injectedLocal.count({stream, seq}) && testDeliveryHold(stream, seq)) return;
    if (_injectedLocal.count({stream, seq}) && !_delayedLocalPublications.count({stream, seq})) {
        // The explicit TEST-ONLY handshake already measured the hold above.
        const bool handshake = cc::testonly::enabled() && _testDelivery &&
            cc::testonly::load(_testDelivery[_nodeId * 4 + stream.cpu].released);
        _delayedLocalPublications.insert({stream, seq});
        auto *event = new EventFunctionWrapper([this, stream, seq] {
            notifyOuterAccessPublished(stream, seq);
        }, "measured local publication delay", true);
        if (!handshake) schedule(event, curTick() + 20000001);
        else delete event;
        inform("[ORDER-INJECT] phase=TRIGGER action=LOCAL_PUBLICATION session=%lu node=%d cpu=%u "
               "contextGeneration=%lu round=%lu argument=1 orderSeq=%lu line=%lu delayTicks=%lu tick=%lu\n",
                stream.session, _nodeId, stream.cpu, stream.generation, _orderInjectionRound,
                seq, live->access.address & ~63ULL,
                handshake ? curTick() - _testPublicationStart.at({stream, seq}) : 20000001UL, curTick());
        if (!handshake) return;
    }
    if ((_orderInjectionArgument & 0x100) && _orderPublicationDelaysRemaining &&
        isDsmAddrCrossNode(live->access.address) &&
        (_addrMap.dsmOffset(live->access.address) & ~63ULL) == 0x280000 &&
        _archStoreLines.count({stream, seq})) {
        --_orderPublicationDelaysRemaining;
        _orderInjectedPublicationSeq = seq;
        _delayedLocalPublications.insert({stream, seq});
        const unsigned profile = (_orderInjectionArgument >> 4) & 3;
        const Tick delay = profile == 2 ? 20000001 : 2000000;
        if (profile == 2) {
            inform("[ORDER-INJECT] phase=PUBLICATION_ACK_HOLD session=%lu node=%d "
                   "cpu=%u contextGeneration=%lu orderSeq=%lu tick=%lu\n",
                   stream.session, _nodeId, stream.cpu, stream.generation, seq, curTick());
        }
        auto *event = new EventFunctionWrapper([this, stream, seq, profile] {
            notifyOuterAccessPublished(stream, seq);
        }, "outer ordered store publication delay", true);
        schedule(event, curTick() + delay);
        inform("[ORDER-INJECT] phase=PUBLICATION_DELAY session=%lu node=%d cpu=%u "
               "contextGeneration=%lu orderSeq=%lu round=%lu stage=%s "
               "delayTicks=%lu eventSeq=%lu tick=%lu\n", stream.session, _nodeId,
               stream.cpu, stream.generation, seq, _orderInjectionRound,
               outerOrderStage(), delay, ++_orderEventSeq, curTick());
        return;
    }
    // This proves local completion-proof reordering only. It is deliberately
    // not counted as wire data reordering / packet loss in the strict checker.
    traceOuterAccess(stream, seq);
    if (_archStoreLines.count({stream, seq})) {
        const auto *entry = _outerOrder.find(stream, seq);
        if (entry) traceOuterQueue("APPLY", cc::order::stamp(entry->access), seq,
                                   entry->access.address, 0);
    }
    const cc::order::Child child{cc::order::ChildKind::Control,
        static_cast<uint16_t>(_nodeId), UINT16_MAX, 0, seq};
    const char *localProof = live->access.store ? "StoreVisible" : "LoadComplete";
    const bool injected = _injectedLocal.erase({stream, seq});
    _delayedLocalPublications.erase({stream, seq});
    orderEvidence(stream, seq, "[ORDER-OBLIGATION] phase=COMPLETE childId=%s kind=%s "
        "proof=%s injected=%d delayTicks=%lu", outerChildId(child).c_str(),
        injected ? "publication" : "local-publication", localProof, injected,
        injected ? (_testPublicationStart.count({stream, seq}) ?
            curTick() - _testPublicationStart.at({stream, seq}) : 20000001UL) : 0UL);
    _testPublicationStart.erase({stream, seq});
    fatal_if(!_outerOrder.childComplete(stream, seq, cc::order::Child{
        cc::order::ChildKind::Control, static_cast<uint16_t>(_nodeId),
        UINT16_MAX, 0, seq}) || !_outerOrder.seal(stream, seq),
        "Unknown local publication identity");
    serviceOuterOrder();
}

void
EPBackend::cancelOuterAccess(const cc::order::Stream &s, uint64_t seq,
                             bool pendingPublication)
{
    if (!_outerOrderEnabled || !seq) return;
    if (_orderObservations && _observedAccesses.erase({s, seq}))
        __atomic_sub_fetch(&_orderObservations[(_nodeId * 4 + s.cpu) * 2], 1, __ATOMIC_RELEASE);
    if (pendingPublication) {
        fatal_if(!_outerOrder.cancelPendingPublication(s, seq),
                 "Unknown pending publication cancellation");
        orderEvidence(s, seq, "[OUTER-ORDER] event=cpu_cancel");
        serviceOuterOrder(); return;
    }
    fatal_if(!_outerOrder.cancel(s, seq), "Unknown cancelled order identity");
    fatal_if(!_outerOrder.childComplete(s, seq, cc::order::Child{
        cc::order::ChildKind::Control, static_cast<uint16_t>(_nodeId),
         UINT16_MAX, 0, seq}), "Unknown cancelled publication identity");
    orderEvidence(s, seq, "[OUTER-ORDER] event=cpu_cancel");
    const cc::order::Child child{cc::order::ChildKind::Control,
        static_cast<uint16_t>(_nodeId), UINT16_MAX, 0, seq};
    orderEvidence(s, seq, "[ORDER-OBLIGATION] phase=CANCEL childId=%s "
        "kind=local-publication proof=Squash", outerChildId(child).c_str());
    serviceOuterOrder();
}

bool
EPBackend::bindOuterChild(const cc::order::Stamp &raw,
                          const cc::order::Child &child)
{
    if (!_outerOrderEnabled || !raw.seq) return true;
    auto existing = _orderChildren.find(child);
    if (existing != _orderChildren.end()) {
        fatal_if(!(existing->second.stream == raw.stream) ||
                 existing->second.seq != raw.seq, "Outer child identity rebound");
        return true;
    }
    const auto *entry = _outerOrder.find(raw.stream, raw.seq);
    fatal_if(!entry, "Outer child has no live architectural parent seq=%lu", raw.seq);
    const auto order = cc::order::stamp(entry->access);
    if (!_outerOrder.addChild(order.stream, order.seq, child)) return false;
    _orderChildren.emplace(child, order);
    _orderRetirements.try_emplace({order.stream, {child.node, child.socket}});
    for (auto &f : _orderFences) {
        if (f.second.fence.stream == order.stream &&
            order.seq <= f.second.fence.cut &&
            cc::order::selected(entry->access, f.second.fence.domain,
                                f.second.fence.access, _wideIsh))
            f.second.targets.try_emplace({child.node, child.socket}, false);
    }
    orderEvidence(order.stream, order.seq, "[ORDER-OBLIGATION] phase=REGISTER "
        "childId=%s kind=%s home=%u:%u", outerChildId(child).c_str(),
        outerChildKind(child.kind), child.node, child.socket);
    return true;
}

cc::order::Stamp
EPBackend::outerChildStamp(const cc::order::Child &child) const
{
    auto i = _orderChildren.find(child);
    return i == _orderChildren.end() ? cc::order::Stamp{} : injectionStamp(i->second);
}

void
EPBackend::finishOuterChild(const cc::order::Child &child)
{
    auto i = _orderChildren.find(child);
    if (i == _orderChildren.end()) return;
    const auto order = i->second;
    const char *proof = child.kind == cc::order::ChildKind::Grant ? "ClearAck" :
        child.kind == cc::order::ChildKind::HAInstall ? "InstallAck" :
        child.kind == cc::order::ChildKind::Atomic ? "AtomicResultAck" :
        child.kind == cc::order::ChildKind::Upgrade ? "InvalidateAck" : "PublicationAck";
    uint64_t measuredDelay = 0;
    if (cc::testonly::enabled() && _testDelivery) {
        const auto &d = _testDelivery[_nodeId * 4 + order.stream.cpu];
        if (cc::testonly::load(d.epoch) == _injectionEpoch &&
            cc::testonly::load(d.released) &&
            cc::testonly::load(d.targetGeneration) == order.stream.generation &&
            cc::testonly::load(d.targetSeq) == order.seq &&
            (cc::testonly::load(d.targetReq) == child.id ||
             (_haEndpointEnabled && child.kind == cc::order::ChildKind::Upgrade &&
              _orderInjectionArgument == 2)))
            measuredDelay = cc::testonly::load(d.delay);
        if (measuredDelay) {
            auto &receipt = _testDelivery[_nodeId * 4 + order.stream.cpu];
            cc::testonly::store(receipt.consumed, 1);
            inform("[ORDER-DELIVERY] phase=CONSUME testOnly=1 epoch=%lu "
                   "contextGeneration=%lu orderSeq=%lu childId=%lu tick=%lu\n",
                   _injectionEpoch, order.stream.generation, order.seq, child.id, curTick());
        }
    }
    orderEvidence(order.stream, order.seq, "[ORDER-OBLIGATION] phase=COMPLETE "
        "childId=%s kind=%s home=%u:%u proof=%s injected=%d delayTicks=%lu", outerChildId(child).c_str(),
        outerChildKind(child.kind), child.node, child.socket, proof,
        measuredDelay != 0, measuredDelay);
    _orderChildren.erase(i);
    fatal_if(!_outerOrder.childComplete(order.stream, order.seq, child),
             "Outer child completed without parent responsibility");
    serviceOuterOrder();
}

bool
EPBackend::submitOuterFence(cc::order::Fence f, std::function<void()> completion)
{
    if (!_outerOrderEnabled) { completion(); return true; }
    for (const auto &s : _outerOrder.streams())
        if (s.first.session == f.stream.session && s.first.cpu == f.stream.cpu &&
            s.first.context == f.stream.context &&
            s.first.generation < f.stream.generation && !outerOrderDrained(s.first))
            return false;
    if (!_outerOrder.beginFence(f)) return false;
    const auto key = std::make_pair(f.stream, f.id);
    if (_orderFences.count(key)) return true;
    auto state = _outerOrder.streams().find(f.stream);
    if (f.id <= state->second.retiredFence) { completion(); return true; }
    PendingOrderFence pending;
    pending.fence = f; pending.completion = std::move(completion);
    const auto &streamState = _outerOrder.streams().at(f.stream);
    const auto measurement = _orderMeasurements.find(f.stream.cpu);
    if (measurement != _orderMeasurements.end()) {
        pending.round = measurement->second.round;
        pending.measurement = measurement->second.stage == 1 ? "precheck" :
                              measurement->second.stage >= 2 ? "scope" : "setup";
        static const char *stages[] = {"setup", "precheck", "ish", "osh", "sy"};
        pending.stage = stages[measurement->second.stage];
        pending.peerStart = measurement->second.peerStart;
    } else {
        pending.round = _orderInjectionRound;
        pending.stage = outerOrderStage();
        if (evidenceWindow(f.stream)) pending.measurement = "completion";
        pending.peerStart = observeOtherPEs(f.stream.cpu).first;
    }
    pending.unrelatedPending = observeOtherPEs(f.stream.cpu).second;
    if (_injectionActive && f.stream == _injectionStream &&
        pending.measurement == "completion" && pending.round == _orderInjectionRound)
        pending.injectionEpoch = _injectionEpoch;
    for (const auto &entry : streamState.audit) {
        if (!_evidenceActive.count(f.stream)) break;
        if (entry.first > f.cut || !cc::order::selected(entry.second,
                f.domain, f.access, _wideIsh)) continue;
        if (!pending.accesses.empty()) pending.accesses += ",";
        pending.accesses += std::to_string(f.stream.session) + ":" +
            std::to_string(_nodeId) + ":" + std::to_string(f.stream.cpu) + ":" +
            std::to_string(f.stream.generation) + ":" + std::to_string(entry.first);
    }
    // Capture actual selected causal endpoints once. No global home mask, and
    // no post-cut request can extend this set.
    for (const auto &child : _orderChildren) {
        if (!(child.second.stream == f.stream) || child.second.seq > f.cut)
            continue;
        const auto *entry = _outerOrder.find(f.stream, child.second.seq);
        if (entry && cc::order::selected(entry->access, f.domain, f.access, _wideIsh))
            pending.targets[{child.first.node, child.first.socket}] = false;
    }
    for (const auto &target : pending.targets) {
        if (!pending.targetList.empty()) pending.targetList += ",";
        pending.targetList += std::to_string(target.first.first) + ":" +
                              std::to_string(target.first.second);
    }
    const auto round = pending.round;
    const auto stage = pending.stage;
    const auto measurementName = pending.measurement;
    _orderFences.emplace(key, std::move(pending));
    const char *kind = f.kind == cc::order::FenceKind::Dmb ? "dmb" : "dsb";
    const char *domain = f.domain == cc::order::Domain::Inner ? "ish" :
                         f.domain == cc::order::Domain::Outer ? "osh" : "sy";
    const char *access = f.access == cc::order::AccessClass::Loads ? "ld" :
                         f.access == cc::order::AccessClass::Stores ? "st" : "all";
    inform("[ORDER-FENCE] phase=BEGIN session=%lu node=%d cpu=%u "
           "contextGeneration=%lu fenceId=%lu cutSeq=%lu kind=%s domain=%s "
            "accessClass=%s round=%lu stage=%s measurement=%s initiator=%d:%u eventSeq=%lu tick=%lu\n",
           f.stream.session, _nodeId, f.stream.cpu, f.stream.generation, f.id,
            f.cut, kind, domain, access, round, stage.c_str(), measurementName.c_str(), _nodeId, f.stream.cpu,
            ++_orderEventSeq, curTick());
    inform("[OUTER-FENCE] event=begin session=%lu node=%d cpu=%u context=%u "
           "generation=%lu fence_id=%lu cut_seq=%lu kind=%u domain=%u "
           "access=%u tick=%lu\n", f.stream.session, _nodeId, f.stream.cpu,
           f.stream.context, f.stream.generation, f.id, f.cut, unsigned(f.kind),
            unsigned(f.domain), unsigned(f.access), curTick());
    if (cc::testonly::enabled() && _testDelivery && measurementName == "completion") {
        auto &d = _testDelivery[_nodeId * 4 + f.stream.cpu];
        fatal_if(cc::testonly::load(d.epoch) != _injectionEpoch,
                 "FAIL_INJECTION_NOT_ARMED: TEST-ONLY delivery epoch");
        const auto observer = cc::testonly::load(d.observer);
        cc::testonly::store(d.observerStart, __atomic_load_n(
            &_orderObservations[observer * 2 + 1], __ATOMIC_ACQUIRE));
        cc::testonly::store(d.generation, f.stream.generation);
        cc::testonly::store(d.cut, f.cut); cc::testonly::store(d.fence, f.id);
        cc::testonly::store(d.open, 1);
        inform("[ORDER-DELIVERY] phase=CUT_OPEN testOnly=1 epoch=%lu fenceId=%lu cutSeq=%lu observer=%lu tick=%lu\n",
               _injectionEpoch, f.id, f.cut, observer, curTick());
    }
    serviceOuterOrder();
    return true;
}

void
EPBackend::serviceOuterOrder()
{
    if (!_outerOrderEnabled || _servicingOuterOrder) return;
    _servicingOuterOrder = true;
    retireArchStores();
    for (auto &item : _orderRetirements) {
        const auto stream = item.first.first;
        const auto route = item.first.second;
        const auto state = _outerOrder.streams().find(stream);
        if (state == _outerOrder.streams().end()) continue;
        const auto cut = state->second.completed;
        const auto fence = state->second.retiredFence;
        if (item.second.inflight || (cut <= item.second.completed &&
                                     fence <= item.second.fence)) continue;
        auto *adapter = getUBAdapter(0);
        if (!adapter) continue;
        UBOuterFenceReqBody body;
        body.fence.stream = stream; body.fence.cut = cut;
        body.terminalEvidence = 1;
        body.retireThrough = state->second.retiredFence;
        const auto key = item.first;
        if (adapter->sendOuterFence(route.first, route.second, body,
            [this, key, cut, fence] {
                auto i = _orderRetirements.find(key);
                if (i != _orderRetirements.end()) {
                    i->second.inflight = false;
                    i->second.completed = cut; i->second.fence = fence;
                }
                serviceOuterOrder();
            })) {
                item.second.inflight = true; item.second.pending = cut;
            }
    }
    for (auto it = _orderFences.begin(); it != _orderFences.end(); ) {
        auto &pending = it->second;
        const auto f = pending.fence;
        pending.unrelatedPending = std::max(pending.unrelatedPending,
                                            observeOtherPEs(f.stream.cpu).second);
        if (cc::testonly::enabled() && _testDelivery && pending.injectionEpoch) {
            const auto &d = _testDelivery[_nodeId * 4 + f.stream.cpu];
            fatal_if(cc::testonly::load(d.epoch) != pending.injectionEpoch,
                     "FAIL_INJECTION_NOT_ARMED: TEST-ONLY live fence epoch changed");
            if (!cc::testonly::load(d.released) || !cc::testonly::load(d.consumed)) {
                ++it; continue;
            }
        }
        if (!_outerOrder.fenceReady(f)) { ++it; continue; }
        if (!pending.snapshot) {
            // Parents are now sealed, so every late child is known. The cut
            // descriptor was frozen at BEGIN; only child deltas may join it.
            std::set<OrderHome> homes;
            pending.accesses.clear(); pending.targetList.clear();
            for (const auto &a : _outerOrder.streams().at(f.stream).audit) {
                if (!_evidenceActive.count(f.stream)) break;
                if (a.first > f.cut || !cc::order::selected(a.second, f.domain, f.access, _wideIsh)) continue;
                if (!pending.accesses.empty()) pending.accesses += ",";
                pending.accesses += std::to_string(f.stream.session) + ":" + std::to_string(_nodeId) + ":" +
                    std::to_string(f.stream.cpu) + ":" + std::to_string(f.stream.generation) + ":" + std::to_string(a.first);
                const int home = isDsmAddrCrossNode(a.second.address) ? homeNodeCrossNode(a.second.address) : _nodeId;
                homes.insert({home, std::max(0, _addrMap.homeSocket(_nodeId, a.second.address))});
            }
            for (const auto &home : homes) {
                auto &list = pending.targets.count(home) ? pending.targetList : pending.elidedList;
                if (!list.empty()) list += ",";
                list += std::to_string(home.first) + ":" + std::to_string(home.second);
            }
            // Bound each physical evidence record, without dropping any member
            // of the immutable predecessor cut.  2800 payload bytes leaves
            // room for the complete descriptor and gem5's logging prefix.
            std::vector<std::string> chunks;
            size_t start = 0;
            while (start < pending.accesses.size()) {
                size_t end = start, entries = 0;
                while (end < pending.accesses.size() && entries < 128) {
                    auto next = pending.accesses.find(',', end);
                    if (next == std::string::npos) next = pending.accesses.size();
                    if (next - start > 2800) break;
                    end = next; ++entries;
                    if (end == pending.accesses.size()) break;
                    ++end;
                }
                if (end < pending.accesses.size() && pending.accesses[end - 1] == ',') --end;
                fatal_if(end <= start, "Fence evidence entry exceeds chunk bound");
                chunks.push_back(pending.accesses.substr(start, end - start));
                start = end + 1;
            }
            if (chunks.empty()) chunks.emplace_back("none");
            const size_t totalEntries = pending.accesses.empty() ? 0 :
                1 + std::count(pending.accesses.begin(), pending.accesses.end(), ',');
            for (size_t index = 0; index < chunks.size(); ++index) {
                const auto &chunk = chunks[index];
                const size_t count = chunk == "none" ? 0 : 1 + std::count(chunk.begin(), chunk.end(), ',');
                inform("[ORDER-FENCE] phase=%s session=%lu node=%d cpu=%u contextGeneration=%lu "
                    "fenceId=%lu cutSeq=%lu kind=%s domain=%s accessClass=%s accesses=%s targets=%s elided=%s "
                    "chunkIndex=%lu chunks=%lu accessCount=%lu totalEntries=%lu "
                    "round=%lu stage=%s measurement=%s initiator=%d:%u clockAligned=1 clockSource=requester-local eventSeq=%lu tick=%lu\n",
                    index == 0 ? "SNAPSHOT" : "SNAPSHOT-ACCESS",
                    f.stream.session, _nodeId, f.stream.cpu, f.stream.generation, f.id, f.cut,
                   f.kind == cc::order::FenceKind::Dmb ? "dmb" : "dsb",
                   f.domain == cc::order::Domain::Inner ? "ish" : f.domain == cc::order::Domain::Outer ? "osh" : "sy",
                   f.access == cc::order::AccessClass::Loads ? "ld" : f.access == cc::order::AccessClass::Stores ? "st" : "all",
                    chunk.c_str(),
                    pending.targetList.empty() ? "none" : pending.targetList.c_str(),
                    pending.elidedList.empty() ? "none" : pending.elidedList.c_str(),
                    index, chunks.size(), count, totalEntries, pending.round,
                    pending.stage.c_str(), pending.measurement.c_str(), _nodeId, f.stream.cpu, ++_orderEventSeq, curTick());
            }
            pending.snapshot = true;
        }
        for (auto &target : pending.targets) {
            if (target.second) continue;
            auto *adapter = getUBAdapter(0);
            if (!adapter) continue;
            UBOuterFenceReqBody body;
            body.fence = f; body.terminalEvidence = 1;
            body.retireThrough = _outerOrder.streams().at(f.stream).retiredFence;
            const auto key = it->first;
            const auto route = target.first;
            if (adapter->sendOuterFence(route.first, route.second, body,
                [this, key, route] {
                    auto p = _orderFences.find(key);
                    if (p != _orderFences.end()) p->second.targets.erase(route);
                    serviceOuterOrder();
                })) target.second = true;
        }
        if (!pending.targets.empty() || !_outerOrder.consumeFence(f)) {
            ++it; continue;
        }
        auto completion = std::move(pending.completion);
        const auto receipt = pending;
        const auto peers = observeOtherPEs(f.stream.cpu);
        const auto progress = peers.first - pending.peerStart;
        if (pending.measurement == "scope") {
            std::string nodes;
            for (int n = 0; n < _addrMap.numNodes(); ++n) {
                if (f.domain == cc::order::Domain::Inner && !_wideIsh && n != _nodeId) continue;
                if (!nodes.empty()) nodes += ",";
                nodes += std::to_string(n);
            }
            size_t participants = 0, postCut = 0;
            std::set<uint32_t> initiators;
            for (const auto &cut : _orderFences) initiators.insert(cut.second.fence.stream.cpu);
            participants = initiators.size();
            for (const auto &child : _orderChildren)
                if (child.second.stream == f.stream && child.second.seq > f.cut &&
                    pending.targets.count({child.first.node, child.first.socket})) ++postCut;
            inform("[ORDER-SCOPE] phase=SNAPSHOT session=%lu node=%d cpu=%u contextGeneration=%lu fenceId=%lu "
                   "cutSeq=%lu round=%lu stage=%s measurement=scope coveredNodes=%s targets=%s "
                   "unrelatedProgress=%lu unrelatedPending=%lu collectiveParticipants=%lu postCutWaited=%lu "
                   "clockSource=requester-local-shared-observation eventSeq=%lu tick=%lu\n", f.stream.session,
                   _nodeId, f.stream.cpu, f.stream.generation, f.id, f.cut, pending.round, pending.stage.c_str(),
                   nodes.c_str(), pending.targetList.empty() ? "none" : pending.targetList.c_str(),
                   progress, pending.unrelatedPending, participants, postCut, ++_orderEventSeq, curTick());
        }
        it = _orderFences.erase(it);
        inform("[OUTER-FENCE] event=return session=%lu node=%d cpu=%u context=%u "
               "generation=%lu fence_id=%lu cut_seq=%lu kind=%u domain=%u "
               "tick=%lu\n", f.stream.session, _nodeId, f.stream.cpu,
               f.stream.context, f.stream.generation, f.id, f.cut,
                unsigned(f.kind), unsigned(f.domain), curTick());
        inform("[ORDER-FENCE] phase=RETURN session=%lu node=%d cpu=%u "
               "contextGeneration=%lu fenceId=%lu cutSeq=%lu kind=%s domain=%s "
                "accessClass=%s pending=0 retireCount=1 round=%lu stage=%s measurement=%s unrelatedProgress=%lu "
               "eventSeq=%lu tick=%lu\n", f.stream.session, _nodeId, f.stream.cpu,
               f.stream.generation, f.id, f.cut,
               f.kind == cc::order::FenceKind::Dmb ? "dmb" : "dsb",
               f.domain == cc::order::Domain::Inner ? "ish" :
                   f.domain == cc::order::Domain::Outer ? "osh" : "sy",
               f.access == cc::order::AccessClass::Loads ? "ld" :
                   f.access == cc::order::AccessClass::Stores ? "st" : "all",
                receipt.round, receipt.stage.c_str(), receipt.measurement.c_str(), progress, ++_orderEventSeq, curTick());
        inform("[FENCE_RETURN] session=%lu node=%d cpu=%u contextGeneration=%lu "
               "fenceId=%lu cutSeq=%lu kind=%s domain=%s accessClass=%s pending=0 "
               "tick=%lu\n", f.stream.session, _nodeId,
               f.stream.cpu, f.stream.generation, f.id, f.cut,
               f.kind == cc::order::FenceKind::Dmb ? "dmb" : "dsb",
               f.domain == cc::order::Domain::Inner ? "ish" :
                   f.domain == cc::order::Domain::Outer ? "osh" : "sy",
               f.access == cc::order::AccessClass::Loads ? "ld" :
                   f.access == cc::order::AccessClass::Stores ? "st" : "all", curTick());
        // Close only after the architectural RETURN is recorded. Home must not
        // expire an injection merely because a younger ARM or tick arrived.
        if (_injectionActive && !(_orderInjectionArgument & 0x100) &&
            f.stream == _injectionStream && receipt.injectionEpoch == _injectionEpoch &&
            receipt.round == _orderInjectionRound && receipt.measurement == "completion") {
            UBOuterFenceReqBody close;
            close.fence.stream = _injectionStream;
            close.fence.id = UINT64_MAX; close.fence.cut = _orderInjectionRound;
            close.acceptedCount = _orderInjectionArgument; close.retireThrough = _injectionEpoch;
            close.reserved[0] = 1; close.reserved[1] = 1; // matching round RETURN
            for (const auto &home : _injectionHomes)
                fatal_if(!getUBAdapter(0)->sendOuterFence(home.first, home.second, close, {}, true),
                         "FAIL_INJECTION_NOT_ARMED: close control capacity");
            _injectionActive = false;
        }
        completion();
        // Fence-response consumption needs a final retirement control even
        // when no younger demand advances the access completion watermark.
        for (auto &r : _orderRetirements)
            if (r.first.first == f.stream && r.second.fence < f.id)
                r.second.completed = std::min(r.second.completed, f.cut);
        // A callback may register another fence; restart from a valid iterator.
        it = _orderFences.begin();
    }
    _servicingOuterOrder = false;
}

bool
EPBackend::outerOrderDrained(const cc::order::Stream &stream) const
{
    if (!_outerOrderEnabled) return true;
    if (!_outerOrder.drained(stream)) return false;
    const auto state = _outerOrder.streams().find(stream);
    if (state == _outerOrder.streams().end()) return true;
    for (const auto &item : _orderRetirements)
        if (item.first.first == stream && (item.second.inflight ||
            item.second.completed < state->second.completed ||
            item.second.fence < state->second.retiredFence)) return false;
    return true;
}

size_t
EPBackend::pendingReservationReleases() const
{
    size_t result = 0;
    for (auto *adapter : _ubAdapters)
        if (adapter) result += adapter->pendingReservationReleases();
    return result;
}

void
EPBackend::printOuterOrderState(bool final) const
{
    size_t children = _orderChildren.size(), acks = 0;
    size_t grants = 0;
    for (const auto &g : _pendingGrantTxns) grants += g.second.valid;
    for (auto *adapter : _ubAdapters)
        if (adapter) acks += adapter->pendingOrderAcks();
    inform("[ORDER-STATE] controller=ep node=%d tick=%lu ordinary_pending=%lu "
           "order_children=%lu pending_fences=%lu pending_clear=%lu "
           "pending_publication=%lu pending_release=%lu pending_order_ack=%lu "
           "store_queue_depth=%lu store_queue_high_water=%lu store_queue_rejected=%lu\n",
           _nodeId, curTick(), _outerOrder.pending(), children, _orderFences.size(),
           grants, _storeQueueDepth, pendingReservationReleases(),
           acks, _storeQueueDepth, _storeQueueHighWater, _storeQueueRejected);
    for (auto *adapter : _ubAdapters) if (adapter) adapter->printOrderState(final);
    if (final) {
        const size_t pending = exitResponsibilities();
        inform("[NODE-STATE] controller=node node=%d final=1 tick=%lu pending=%lu\n",
               _nodeId, curTick(), pending);
        if (_orderInjectionArgument & 0x100) printOuterQueueSummary();
        // The footer is a completeness/checksum receipt, not inferred EOF.
        auto *self = const_cast<EPBackend *>(this);
        if (self->_orderEvidence) {
            fatal_if(gzclose(self->_orderEvidence) != Z_OK,
                     "FAIL_OBSERVATION: cannot close order evidence");
            self->_orderEvidence = nullptr;
        }
    }
}

size_t
EPBackend::exitResponsibilities() const
{
    size_t pending = _outerOrder.pending() + _orderChildren.size() +
        _pendingReadTxns.size() + _haRemoteMisses.size() + _storeQueueDepth +
        _archStoreDepth + _orderFences.size();
    for (const auto &g : _pendingGrantTxns) pending += g.second.valid;
    for (auto *adapter : _ubAdapters) if (adapter) pending += adapter->exitResponsibilities();
    for (const auto &r : _orderRetirements) pending += r.second.inflight;
    return pending;
}

void
EPBackend::initOrderObservations()
{
    if (!_outerOrderEnabled) return;
    const char *ipc = std::getenv("E2E_IPC_DIR");
    if (!ipc) return;
    const auto path = std::string(ipc) + "/order-observation-" + std::to_string(_orderSession);
    const int fd = ::open(path.c_str(), O_RDWR | O_CREAT, 0600);
    const size_t bytes = _addrMap.numNodes() * 4 * 2 * sizeof(uint64_t);
    fatal_if(fd < 0 || ::ftruncate(fd, bytes), "Cannot allocate diagnostic observation page");
    void *page = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    ::close(fd);
    fatal_if(page == MAP_FAILED, "Cannot map diagnostic observation page");
    _orderObservations = static_cast<uint64_t *>(page);
}

std::pair<uint64_t, uint64_t>
EPBackend::observeOtherPEs(uint32_t cpu) const
{
    uint64_t progress = 0, pending = 0;
    if (_orderObservations)
        for (int pe = 0; pe < _addrMap.numNodes() * 4; ++pe) {
            if (pe == _nodeId * 4 + int(cpu)) continue;
            pending += __atomic_load_n(&_orderObservations[pe * 2], __ATOMIC_ACQUIRE);
            progress += __atomic_load_n(&_orderObservations[pe * 2 + 1], __ATOMIC_ACQUIRE);
        }
    return {progress, pending};
}

int
EPBackend::markOuterMeasurement(int context, int cpu, uint64_t round, uint64_t stage)
{
    if (stage > 4) return -22;
    for (const auto &instance : _backendInstances) {
        auto *backend = instance.second;
        if (!backend->_outerOrderEnabled) continue;
        backend->_orderMeasurements[cpu] = Measurement{round, stage, backend->observeOtherPEs(cpu).first};
    }
    return 0;
}

std::string
EPBackend::outerQueueStage() const
{
    const auto cap = _orderInjectionArgument & 3;
    return cap == 1 ? "capacity-1" : cap == 2 ? "capacity-2" : "capacity-default";
}

const char *
EPBackend::outerOrderStage() const
{
    if (_orderInjectionArgument & 0x100) {
        const auto cap = _orderInjectionArgument & 3;
        return cap == 1 ? "capacity-1" : cap == 2 ? "capacity-2" : "capacity-default";
    }
    switch (_orderInjectionArgument) {
      case 1: return "publication";
      case 2: return "invalidate";
      case 3: return "clear";
      case 4: return "install";
      default: return "main";
    }
}

std::string
EPBackend::outerChildId(const cc::order::Child &c) const
{
    return std::to_string(unsigned(c.kind)) + ":" + std::to_string(c.node) +
        ":" + std::to_string(c.socket) + ":" + std::to_string(c.source) +
        ":" + std::to_string(c.id);
}

const char *
EPBackend::outerChildKind(cc::order::ChildKind kind) const
{
    switch (kind) {
      case cc::order::ChildKind::Grant: return "clear";
      case cc::order::ChildKind::HAInstall: return "install";
      case cc::order::ChildKind::Atomic: return "atomic";
      case cc::order::ChildKind::Upgrade: return "invalidate";
      case cc::order::ChildKind::Publication:
      case cc::order::ChildKind::StoreCommit: return "publication";
      default: return "local-publication";
    }
}

void
EPBackend::traceArchitectureStore(const char *phase, const cc::order::Stream &stream,
                                  uint64_t seq, uint64_t address, uint64_t value,
                                  uint64_t previous, uint64_t guard)
{
    const char *tc = std::getenv("EP_ORDER_TC");
    if (!tc || std::string(tc) != "261" || !seq || _nodeId != 0 || stream.cpu != 0 ||
        (address & 0x7ffffffULL) != 0x240000 || !value) return;
    // Values come from the actual STR packet, including both equal-value STRs.
    // Do not infer stores from guest round markers or a final memory value.
    inform("[ORDER-STORE] phase=%s session=%lu node=%d cpu=%u contextGeneration=%lu "
           "orderSeq=%lu line=%lu value=%lu round=%lu sameValue=%d eventSeq=%lu tick=%lu\n",
           phase, stream.session, _nodeId, stream.cpu, stream.generation, seq,
           address, value, value - 1, previous == value, ++_orderEventSeq, curTick());
    if (std::string(phase) == "APPLY") {
        // Coverage is cumulative over actual same-line stores in this run. The
        // two deliberate same-value STRs and the dirty-owner/guard observations
        // need not coincide in one store packet for the run to cover all three.
        _storeCoverageSameValue |= previous == value;
        _storeCoverageDirtyOwner |= value == 1 && previous == 0;
        _storeCoverageNeighborGuard |= guard == 0x5a5aa5a5ULL;
        inform("[ORDER-STORE-COVERAGE] sameValue=%d dirtyOwnerTransfer=%d neighborGuard=%d "
               "session=%lu node=%d cpu=%u contextGeneration=%lu orderSeq=%lu tick=%lu\n",
               _storeCoverageSameValue, _storeCoverageDirtyOwner, _storeCoverageNeighborGuard,
               stream.session, _nodeId, stream.cpu, stream.generation, seq, curTick());
    }
}

void
EPBackend::traceOuterAccess(const cc::order::Stream &stream, uint64_t seq)
{
    const auto *entry = _outerOrder.find(stream, seq);
    if (!entry) return;
    std::string children;
    for (const auto &c : entry->children) {
        if (!children.empty()) children += ",";
        children += outerChildId(c.first);
    }
    const auto &a = entry->access;
    const int home = isDsmAddrCrossNode(a.address) ? homeNodeCrossNode(a.address) : _nodeId;
    int socket = _addrMap.homeSocket(_nodeId, a.address);
    if (socket < 0) socket = 0;
    orderEvidence(stream, seq, "[ORDER-ACCESS] kind=%s home=%d:%d targetNode=%d acquire=%d release=%d line=%lu children=%s",
           a.load && a.store ? "atomic" : a.store ? "store" : "load", home,
            socket, home, a.acquire, a.release, a.address & ~63ULL, children.c_str());
}

void
EPBackend::printOuterQueueSummary() const
{
    inform("[ORDER-QUEUE] phase=SUMMARY node=%d stage=%s capacity=%lu "
           "maxDepth=%lu rejected=%lu retried=%lu independentProgress=%lu "
           "dataReordered=%lu ackLost=%lu ackDuplicated=%lu lateClearTicks=%lu oldTombstoneTicks=10000000 tick=%lu\n",
           _nodeId, outerOrderStage(), _storeQueueCapacity, _archStoreHighWater,
           _storeQueueRejected, _storeQueueRetried, _queueIndependentProgress,
            _queueDataReordered, _queueAckLost, _queueAckDuplicated, _queueLateClearTicks, curTick());
}

void
EPBackend::traceOuterQueue(const char *phase, const cc::order::Stamp &order,
                            uint64_t id, uint64_t line, int socket, uint64_t value)
{
    if (!_outerOrderEnabled || !order.seq) return;
    const auto arch = _archStoreCommitIds.find({order.stream, order.seq});
    if (arch == _archStoreCommitIds.end()) return;
    if (!(_orderInjectionArgument & 0x100)) return;
    const auto found = _archStoreLines.find({order.stream, order.seq});
    if (found == _archStoreLines.end()) return;
    const auto offset = std::get<2>(found->second);
    socket = std::get<1>(found->second);
    if (offset != 0x280000 && offset != 0x281000) return;
    const auto q = _archStoreQueues.find(found->second);
    const size_t depth = q == _archStoreQueues.end() ? 0 : q->second.size();
    const auto measurement = _orderMeasurements.find(order.stream.cpu);
    const auto round = measurement == _orderMeasurements.end() ?
        _orderInjectionRound : measurement->second.round;
    id = arch->second;
    inform("[ORDER-QUEUE] phase=%s session=%lu node=%d socket=%d cpu=%u "
           "contextGeneration=%lu orderSeq=%lu commitId=%lu line=%lu "
           "value=%lu stage=%s capacity=%lu depth=%lu round=%lu independent=%d eventSeq=%lu tick=%lu\n",
           phase, order.stream.session, _nodeId, socket, order.stream.cpu,
           order.stream.generation, order.seq, id, offset, value,
           outerQueueStage().c_str(), _storeQueueCapacity, depth,
           round, offset == 0x281000,
           ++_orderEventSeq, curTick());
}

void
EPBackend::noteStoreQueueBackpressure(uint64_t line, int socket)
{
    ++_storeQueueRejected;
    // Diagnostic only: first occurrence and powers of two. Exact ADMIT/RETRY
    // identities and queue high-water/total remain in authoritative evidence.
    if (_storeQueueRejected & (_storeQueueRejected - 1)) return;
    inform("[ORDER-QUEUE-PRESSURE] phase=REJECT node=%d socket=%d line=%lu "
           "stage=%s capacity=%lu rejected=%lu eventSeq=%lu tick=%lu\n",
           _nodeId, socket, line, outerQueueStage().c_str(), _storeQueueCapacity,
           _storeQueueRejected, ++_orderEventSeq, curTick());
}

void
EPBackend::writeOrderEvidence(const std::string &record)
{
    const char *root = std::getenv("EP_ORDER_EVIDENCE_ROOT");
    if (!root) {
        inform("%s", record.c_str());
        return;
    }
    if (!_orderEvidence) {
        const auto path = std::string(root) + "/order-node" +
                          std::to_string(_nodeId) + ".oev.gz";
        _orderEvidence = gzopen(path.c_str(), "wb1");
        fatal_if(!_orderEvidence, "FAIL_OBSERVATION: cannot create %s", path);
        gzbuffer(_orderEvidence, 64 * 1024);
        const char *header = "[ORDER-EVIDENCE] version=2 scope=measured\n";
        fatal_if(gzputs(_orderEvidence, header) <= 0, "Cannot write evidence schema");
    }
    // Lossless dictionary compression, no identity/terminal sampling. Every
    // REGISTER is visible immediately, including a producer crash before ACK.
    fatal_if(gzwrite(_orderEvidence, record.data(), record.size()) != int(record.size()),
             "FAIL_OBSERVATION: cannot flush order evidence");
    // Flush complete bounded frames, not each individual access field. Worst
    // visibility lag is 64 KiB, independent of total history size.
    _orderEvidenceFrame += record.size();
    if (_orderEvidenceFrame >= 64 * 1024) {
        fatal_if(gzflush(_orderEvidence, Z_SYNC_FLUSH) != Z_OK, "Evidence frame flush failed");
        _orderEvidenceFrame = 0;
    }
    if (!_orderEvidenceFlushPending) {
        _orderEvidenceFlushPending = true;
        schedule(new EventFunctionWrapper([this] {
            if (_orderEvidence && _orderEvidenceFrame) {
                fatal_if(gzflush(_orderEvidence, Z_SYNC_FLUSH) != Z_OK, "Evidence timed flush failed");
                _orderEvidenceFrame = 0;
            }
            _orderEvidenceFlushPending = false;
        }, "bounded live evidence flush", true), curTick() + 1000000);
    }
    _orderEvidenceBytes = gzoffset(_orderEvidence);
    // The supervisor owns the configurable real-filesystem reserve. No per-node
    // byte quota: a long, valid trace is not a protocol failure.
    if (const char *diagnostic = std::getenv("EP_ORDER_DIAGNOSTIC"))
        if (std::string(diagnostic) == "1") inform("%s", record.c_str());
}

bool
EPBackend::evidenceCandidate(const cc::order::Stream &stream) const
{
    const char *tc = std::getenv("EP_ORDER_TC");
    if (!tc) return true;
    // Keep the current initiator generation's prelude in memory until ARM.
    // A measured fence selects its WHOLE same-generation prefix, including
    // stack accesses preceding ARM. Unselected generations never reach disk.
    return ((std::string(tc) == "260" || std::string(tc) == "264") &&
            _nodeId == 0 && stream.cpu == 0) || evidenceWindow(stream);
}

bool
EPBackend::evidenceWindow(const cc::order::Stream &stream) const
{
    const char *tc = std::getenv("EP_ORDER_TC");
    if (!tc) return true;
    if (std::string(tc) == "260")
        return _injectionActive && !(_orderInjectionArgument & 0x100) &&
            stream.cpu == _injectionStream.cpu && stream.context == _injectionStream.context;
    if (std::string(tc) == "264") {
        const auto m = _orderMeasurements.find(stream.cpu);
        return m != _orderMeasurements.end() && m->second.stage > 0;
    }
    // Other contracts have their own measured ORDER-STORE/QUEUE/RELAY/litmus
    // records. Local stack, rendezvous and polling accesses are not evidence.
    return false;
}

bool EPBackend::injectionAccess(const cc::order::Access &a) const
{
    if (!_injectionActive || a.stream.session != _injectionStream.session ||
        a.stream.cpu != _injectionStream.cpu || a.stream.context != _injectionStream.context ||
        a.stream.generation < _injectionStream.generation) return false;
    const auto line = a.address & 0x7ffffc0ULL;
    return (_orderInjectionArgument & 0x100) ?
        (line == 0x280000 || line == 0x281000) :
        line == cc::testonly::targetOffset(_orderInjectionArgument);
}

cc::order::Stamp EPBackend::injectionStamp(cc::order::Stamp stamp) const
{
    const auto *entry = _outerOrder.find(stamp.stream, stamp.seq);
    if (entry && injectionAccess(entry->access)) cc::order::setInjectionEpoch(stamp, _injectionEpoch);
    return stamp;
}

void EPBackend::revokeOuterReservation(const CoherenceMessage &m)
{
    for(auto *seq:_atomicSequencers)
        if(seq->atomicMonitorMatches(m.b.invalidateReq.monitorCpu,m.b.invalidateReq.monitorContext,
                                     m.b.invalidateReq.monitorGeneration))
        seq->revokeOuterReservation(m.h.localLinePa,m.b.invalidateReq.parentAtomicReqId,
                                   m.b.invalidateReq.predecessorEpoch);
}

} // namespace ruby
} // namespace gem5
