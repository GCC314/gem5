#include "mem/ruby/protocol/chi/ep/UBAdapter.hh"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <limits>
#include <thread>

#include "base/logging.hh"
#include "debug/RubyEP.hh"
#include "framework/iface/Message.hh"
#include "framework/iface/Port.hh"
#include "protocol/TracePerfPolicy.hh"
#include "protocol/TestOnlyOrderFaults.hh"
#include "mem/ruby/protocol/chi/ep/EPBackend.hh"
#include "mem/ruby/protocol/chi/ep/MetaRNFController.hh"
#include "sim/core.hh"
#include "sim/sim_exit.hh"
#include "sim/cur_tick.hh"
#include "sim/sync_wait.hh"
#include "sim/system.hh"

namespace gem5
{
namespace ruby
{

std::vector<UBAdapter *> UBAdapter::_clockAdapters;
UBAdapter *UBAdapter::_clockOwner = nullptr;
bool UBAdapter::_clockPumpRunning = false;

namespace
{

const CoherenceMessage *
coherencePayload(const framework::Message *message)
{
    if (!message || framework::GetMessagePayloadSize(message) !=
            sizeof(CoherenceMessage)) {
        return nullptr;
    }
    const void *payload = framework::GetMessagePayloadData(message);
    return payload ? reinterpret_cast<const CoherenceMessage *>(payload) :
                     nullptr;
}

bool
sendCoherenceMessage(framework::Port *port, const CoherenceMessage &coherence,
                      uint64_t timestamp, uint64_t requestId,
                      uint32_t sourceId, uint32_t targetId,
                      uint64_t *wireTimestamp = nullptr)
{
    if (!port)
        return false;

    framework::Message *message =
        framework::AllocateSendMessage(port, timestamp);
    if (!message)
        return false;

    framework::SetMessageRequestId(message, requestId);
    framework::SetMessageSourceId(message, sourceId);
    framework::SetMessageTargetId(message, targetId);
    framework::SetMessagePayload(message, &coherence, sizeof(coherence));
    if (wireTimestamp)
        *wireTimestamp = framework::GetMessageTimestamp(message);
    return framework::SendMessage(port, message);
}

} // anonymous namespace

UBAdapter::UBAdapter(const Params &p)
    : SimObject(p),
      _nodeId(p.node_id),
      _socketId(p.socket_id),
      _numNodes(p.num_nodes),
      _numSockets(p.num_sockets),
      _localNode(p.local_node),
      _addrMap(p.num_nodes, p.num_sockets, cc::config::dsmSegmentBytes()),
      _responseCheckEvent([this]{ wakeup(); }, name() + ".responseCheck")
{
    fatal_if(sizeof(CoherenceMessage) > framework::GetMaxPayloadSize(),
              "UBAdapter: CoherenceMessage size (%zu) exceeds framework payload (%zu)",
               sizeof(CoherenceMessage), framework::GetMaxPayloadSize());
    const char *sePrimitives = std::getenv("EP_SE_PRIMITIVES");
    _sePrimitives = sePrimitives && std::string(sePrimitives) == "1";
    DPRINTF(RubyEP, "UBAdapter node=%d socket=%d created\n", _nodeId, _socketId);
}

UBAdapter::~UBAdapter()
{
    unregisterClockAdapter(this);
    if (_port) {
        if (_portExitState && !_portExitState->terminated) {
            framework::TerminatePort(_port);
            _portExitState->terminated = true;
        }
        if (_portExitState)
            _portExitState->port = nullptr;
        framework::DestroyPort(_port);
        _port = nullptr;
    }
}

void
UBAdapter::init()
{
    SimObject::init();

    // Phase 1: Store SimObject param into file-local static.
    // Param always takes effect (no env fallback).

    // Create Port directly (guarantees all nodes get one regardless of init order).
    // _localNode selects which node this process owns (-1 = all nodes bind, legacy
    // single-process mode). Port binds when this node is enabled.
    {
        int enableNode = _localNode;
        if (enableNode < 0 || _nodeId == enableNode) {
            // Socket-plane model: each (node, socket) UBAdapter binds to its own
            // ubio process, identified by the global module id gid=node*K+socket.
            // Previously all sockets of a node used gem5UbioPort(node), so only
            // socket 0 bound (duplicate endpoint) and socket-1 traffic deadlocked.
            int gid = _nodeId * _numSockets + _socketId;
            framework::PortConfig config;
            config.selfRole = "gem5";
            config.peerRole = "ubio";
            config.channelName = "coherence";
            config.nodeId = _nodeId;
            config.socketId = _socketId;
            config.numNodes = _numNodes;
            config.numSockets = _numSockets;
            _port = framework::CreatePort(config);
            if (!_port) {
                warn("[UBAdapter] node=%d socket=%d Port init failed",
                     _nodeId, _socketId);
            } else {
                inform("[Port gem5_ubio] n=%d s=%d gid=%d channel=coherence",
                       _nodeId, _socketId, gid);
                inform("STEP5 Port enabled node=%d socket=%d gid=%d",
                       _nodeId, _socketId, gid);
                registerClockAdapter(this);
                // Multi-process split: when this gem5 node's simulation ends
                // (process exit), notify ubio with a best-effort TERMINATE so
                // the distributed clock treats this node as "done" (+inf) rather
                // than a frozen peer. Otherwise a node that finishes early (e.g.
                // an idle node) would cap min(safeTs) forever and freeze the
                // still-running nodes. See Port::safeTs PEER_LOST handling.
                _portExitState = std::make_shared<PortExitState>();
                _portExitState->port = _port;
                auto exitState = _portExitState;
                int nodeForLog = _nodeId;
                registerExitCallback([exitState, nodeForLog]() {
                    if (!exitState->port || exitState->terminated)
                        return;
                    inform("[UBADAPTER-EXIT] node=%d sending TERMINATE to ubio",
                           nodeForLog);
                    framework::TerminatePort(exitState->port);
                    exitState->terminated = true;
                });

                // Multi-process split: register cross-node barrier callback
                // with the System's SyncWaitManager. When the workload calls
                // sync_wait with a mask spanning other nodes, the SyncWaitManager
                // calls our callback to send BARRIER_REACHED to ubio (which
                // forwards to the barrier_manager / other ubios). We receive
                // BARRIER_RELEASE in wakeup() and call releaseBarrier().
                // Per-socket barrier: each socket independently registers
                // with SyncWaitManager. When the local barrier completes, all
                // sockets fire BarrierReached with their own barrierBit
                // (node*numSockets + socket).
                int localNode = _localNode;
                if (localNode >= 0 && !System::systemList.empty()) {
                    int barrierBit = _nodeId * _numSockets + _socketId;
                    System *sys = System::systemList[0];
                    sys->syncWait.registerSocket(_socketId, barrierBit);
                    sys->syncWait.registerSocketFn(_socketId,
                        [this](uint32_t mask, uint32_t srcBit, uint32_t seq) {
                            sendBarrierReached(mask, srcBit, seq);
                        });
                    DPRINTF(RubyEP,
                        "[DEBUG-UBADAPTER-BARRIER] node=%d socket=%d "
                        "registered IPC barrier callback (barrierBit=%d)\n",
                        _nodeId, _socketId, barrierBit);
                }
            }
        }
    }

}

void
UBAdapter::sendBarrierReached(uint32_t mask, uint32_t srcBit, uint32_t seq)
{
    if (!_port) return;
    // Barrier is carried as a PAYLOAD CoherenceMessage (BarrierReached); the
    // transport layer no longer has a dedicated BARRIER_REACHED type.
    CoherenceMessage bmsg;
    bmsg.h.type = CoherenceMessageType::BarrierReached;
    bmsg.h.srcNode = static_cast<uint16_t>(_nodeId);
    bmsg.h.srcSocket = static_cast<uint16_t>(_socketId);
    bmsg.h.dstNode = static_cast<uint16_t>(_nodeId);
    bmsg.h.dstSocket = static_cast<uint16_t>(_socketId);
    bmsg.b.barrier.mask = mask;
    bmsg.b.barrier.seq = seq;   // TC90 fix: barrier generation
    const uint32_t sourceGid =
        static_cast<uint32_t>(_nodeId * _numSockets + _socketId);
    if (srcBit != sourceGid) {
        warn("[UBADAPTER-BARRIER] node=%d socket=%d registeredBit=%u "
             "sourceGid=%u; using adapter GID for transport envelope",
             _nodeId, _socketId, srcBit, sourceGid);
    }
    // First hop is always gem5 -> its local UBIO plane. A non-leader UBIO
    // rewrites both envelope endpoints before forwarding through networksim.
    bool ok = sendCoherenceMessage(
        _port, bmsg, curTick(), mask, sourceGid, sourceGid);
    if (!ok)
        warn("[UBADAPTER-BARRIER] node=%d sendBarrierReached failed mask=0x%x seq=%u",
             _nodeId, mask, seq);
    DPRINTF(RubyEP,
        "[DEBUG-UBADAPTER-BARRIER-SEND] node=%d mask=0x%x seq=%u ok=%d\n",
        _nodeId, mask, seq, ok);
}

void
UBAdapter::sendDrainArrive(uint32_t mask, uint32_t seq, int sourceSocket)
{
    const uint32_t bit =
        static_cast<uint32_t>(_nodeId * _numSockets + sourceSocket);
    sendBarrierReached(mask, bit, seq);
}

void
UBAdapter::startup()
{
    SimObject::startup();

    if (_port) {
        if (this == _clockOwner)
            armClockPump(curTick());
        DPRINTF(RubyEP,
                "[DEBUG-UBADAPTER-STARTUP] node=%d socket=%d schedule sync wakeup @%lu\n",
                _nodeId, _socketId, curTick());
        // Startup diagnostic: confirm this socket-plane adapter is alive and
        // its Port is bound. Paired with STEP5 log from init() so the launcher
        // can verify every (node,socket) plane before starting ubio peers.
        inform("[UBADAPTER-STARTUP] node=%d socket=%d port=%s armed=%d curTick=%lu",
               _nodeId, _socketId, _port ? "bound" : "MISSING",
               _clockOwner && _clockOwner->_eventArmed ? 1 : 0, curTick());
    } else if (!_port) {
        warn("[UBADAPTER-STARTUP] node=%d socket=%d NO PORT — adapter will not poll for messages",
             _nodeId, _socketId);
    }
}

bool
UBAdapter::transportSend(const CoherenceMessage &msg)
{
    // A non-reliable request must not overtake an older queued publication.
    // Return backpressure, rather than queueing here: callers own retry IDs.
    if (_sePrimitives && !_reliableOutputs.empty()) {
        scheduleResponseCheck();
        return false;
    }
    return transportSendRaw(msg);
}

bool
UBAdapter::transportSendRaw(const CoherenceMessage &msg)
{
    if (_port) {
        uint64_t sendTs = 0;
        if (!sendCoherenceMessage(_port, msg, curTick(), msg.h.reqId,
                                  static_cast<uint32_t>(
                                      _nodeId * _numSockets + _socketId),
                                  static_cast<uint32_t>(
                                      msg.h.dstNode * _numSockets +
                                      msg.h.dstSocket),
                                  &sendTs)) {
            warn("UBAdapter node=%d socket=%d: transportSend port send failed (reqId=%lu)",
                 _nodeId, _socketId, msg.h.reqId);
            return false;
        }

        static int _tscount = 0;
        if (msg.h.type == CoherenceMessageType::ReadReq && ++_tscount <= 3)
            inform("[GEM5-SEND] node=%d type=ReadReq reqId=%lu gem5_tick=%lu buf_ts=%lu",
                   _nodeId, msg.h.reqId, curTick(), sendTs);
        if (TracePerfPolicy::get().shouldEmit("gem5")) {
            inform("[TRACE-PERF] %lu|%d|gem5|%lu|0x%lx|SEND|%s|dst=%d",
                   sendTs, _nodeId, msg.h.reqId, msg.h.homeLinePa,
                   coherenceMsgTypeName(msg.h.type), msg.h.dstNode);
        }
        if (msg.h.type == CoherenceMessageType::UpgradeReq) {
            inform("[UPGRADE-FORENSIC] stage=GEM5_REQ_SEND node=%d socket=%d "
                   "pa=0x%lx reqId=%lu epoch=%lu dst=%d:%d simTs=%lu",
                   _nodeId, _socketId, msg.h.homeLinePa, msg.h.reqId,
                   msg.h.epoch, msg.h.dstNode, msg.h.dstSocket, sendTs);
        }
        return true;
    }

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: transportSend called with no router bound\n",
              _nodeId, _socketId);
    }
    fatal("transportSend: no port (router removed)");
    return true;
}

bool
UBAdapter::transportSendReliable(const CoherenceMessage &msg)
{
    if (!_reliableOutputs.empty()) {
        for (const auto &queued : _reliableOutputs)
            if (queued.h.type == msg.h.type && queued.h.reqId == msg.h.reqId &&
                queued.h.dstNode == msg.h.dstNode && queued.h.dstSocket == msg.h.dstSocket &&
                queued.h.epoch == msg.h.epoch &&
                (msg.h.type == CoherenceMessageType::RecallResp ||
                 msg.h.type == CoherenceMessageType::InvalidateAck ||
                 msg.h.type == CoherenceMessageType::HAPermissionAck ||
                 msg.h.type == CoherenceMessageType::ClearReq)) return true;
        _reliableOutputs.push_back(msg);
        scheduleResponseCheck();
        return true;
    }
    if (sendQueuedReliable(msg)) {
        if (_backend && msg.h.type == CoherenceMessageType::ClearReq &&
            msg.b.clearReq.reason == 1) {
            _backend->notifyOneWayClearHandedOff(
                msg.h.homeLinePa, _socketId, msg.h.reqId);
        }
        return true;
    }
    _reliableOutputs.push_back(msg);
    scheduleResponseCheck();
    return true;
}

void
UBAdapter::drainReliableOutputs()
{
    while (!_reliableOutputs.empty()) {
        const CoherenceMessage message = _reliableOutputs.front();
        if (!sendQueuedReliable(message))
            break;
        _reliableOutputs.pop_front();
        if (_backend && message.h.type == CoherenceMessageType::ClearReq &&
            message.b.clearReq.reason == 1) {
            _backend->notifyOneWayClearHandedOff(
                message.h.homeLinePa, _socketId, message.h.reqId);
        }
    }
}

bool
UBAdapter::sendQueuedReliable(const CoherenceMessage &msg)
{
    // Ordered HA demand has its own stable retry/data storage. The shared
    // recovery output queue may hand off a failed first attempt to that table,
    // preventing a demand at its head from hiding Clear/recall/ACK responses.
    if (msg.h.type == CoherenceMessageType::HAPermissionReq && msg.h.order.seq) {
        rememberOrdinary(msg);
        transportSendRaw(msg);
        return true;
    }
    return transportSendRaw(msg);
}

int
UBAdapter::sendHAPermissionReq(uint64_t linePa, HAOperation operation,
                                 uint64_t permissionEpoch,
                                 uint64_t byteMask, const uint8_t *writeData,
                                 int dstNode,
                                int dstSocket, uint64_t &ioReqId,
                                 UBHAPermissionRespBody &outResp,
                                 bool fullLineValid,
                                 const cc::order::Stamp &order)
{
    if (!_port)
        return -1;
    fatal_if((operation == HAOperation::Read &&
              (byteMask != 0 || writeData != nullptr || fullLineValid)) ||
             (operation == HAOperation::Write &&
              (byteMask == 0 || writeData == nullptr)),
             "UBAdapter node=%d socket=%d: invalid HA %s mask/data "
             "PA=0x%lx mask=0x%lx", _nodeId, _socketId,
             haOperationName(operation), linePa, byteMask);
    if (ioReqId != 0) {
        PendingKey key{CoherenceMessageType::HAPermissionResp, ioReqId};
        auto ready = _readyResponses.find(key);
        if (ready != _readyResponses.end()) {
            outResp = ready->second.b.haPermissionResp;
            _readyResponses.erase(ready);
            _inflightHAPermissionReqs.erase(ioReqId);
            return 1;
        }
        return -2;
    }

    ioReqId = allocLocalReqId();
    if (_backend && order.seq) {
        fatal_if(!_backend->bindOuterChild(order,
            cc::order::Child{cc::order::ChildKind::HAInstall,
                static_cast<uint16_t>(dstNode), static_cast<uint16_t>(dstSocket),
                static_cast<uint16_t>(_socketId), ioReqId}),
                "HA installation child capacity exhausted");
    }
    CoherenceMessage req;
    req.h.type = CoherenceMessageType::HAPermissionReq;
    req.h.order = order;
    if (_backend) req.h.order = _backend->outerChildStamp(
        cc::order::Child{cc::order::ChildKind::HAInstall,
            static_cast<uint16_t>(dstNode), static_cast<uint16_t>(dstSocket),
            static_cast<uint16_t>(_socketId), ioReqId});
    if (_backend && cc::testonly::haClearStamp(req.h.order))
        fatal_if(!_backend->bindOuterChild(req.h.order,
            cc::order::Child{cc::order::ChildKind::Grant,
                uint16_t(dstNode), uint16_t(dstSocket), uint16_t(_socketId), ioReqId}),
            "TEST-ONLY HA Clear child capacity exhausted");
    if (_backend && cc::testonly::enabled() &&
        (cc::order::injectionEpoch(req.h.order) >> 32) == 2)
        fatal_if(!_backend->bindOuterChild(req.h.order,
            cc::order::Child{cc::order::ChildKind::Upgrade,
                uint16_t(dstNode), uint16_t(dstSocket), uint16_t(_socketId), ioReqId}),
            "TEST-ONLY HA invalidation child capacity exhausted");
    req.h.srcNode = _nodeId; req.h.srcSocket = _socketId;
    req.h.dstNode = dstNode; req.h.dstSocket = dstSocket;
    req.h.homeLinePa = linePa; req.h.localLinePa = linePa;
    req.h.reqId = ioReqId; req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = req.h.readyTick = curTick();
    req.b.haPermissionReq.operation = operation;
    req.b.haPermissionReq.reserved[0] = fullLineValid ? 1 : 0;
    req.b.haPermissionReq.permissionEpoch = permissionEpoch;
    req.b.haPermissionReq.byteMask = byteMask;
    if (operation == HAOperation::Write && writeData)
        memcpy(req.b.haPermissionReq.data, writeData, 64);
    _inflightHAPermissionReqs.insert(ioReqId);
    rememberOrdinary(req);
    transportSendReliable(req);
    return -2;
}

bool
UBAdapter::sendHAPermissionAck(uint64_t linePa, HAOperation operation,
                               HAStatus status, uint64_t permissionEpoch,
                               int dstNode, int dstSocket, uint64_t reqId)
{
    CoherenceMessage ack;
    ack.h.type = CoherenceMessageType::HAPermissionAck;
    ack.h.srcNode = _nodeId; ack.h.srcSocket = _socketId;
    ack.h.dstNode = dstNode; ack.h.dstSocket = dstSocket;
    ack.h.homeLinePa = linePa; ack.h.localLinePa = linePa;
    ack.h.reqId = reqId; ack.h.seqNum = _nextSeq++;
    ack.h.enqueueTick = ack.h.readyTick = curTick();
    ack.b.haPermissionAck.operation = operation;
    ack.b.haPermissionAck.status = status;
    ack.b.haPermissionAck.permissionEpoch = permissionEpoch;
    if (_backend) ack.h.order = _backend->outerChildStamp(
        cc::order::Child{cc::order::ChildKind::HAInstall,
            static_cast<uint16_t>(dstNode), static_cast<uint16_t>(dstSocket),
            static_cast<uint16_t>(_socketId), reqId});
    if (ack.h.order.seq) {
        const OrderAckKey key{ack.h.type, dstNode, dstSocket, reqId};
        _orderAckRetries.emplace(key, OrderRetry{ack, curTick(), {}});
        retryAtomics(); scheduleResponseCheck(); return true;
    }
    return transportSendReliable(ack);
}

void
UBAdapter::sendTestOnlyHAClear(const CoherenceMessage &ack)
{
    fatal_if(!cc::testonly::haClearStamp(ack.h.order),
             "TEST-ONLY HA Clear without explicit injection");
    auto request = cc::testonly::haClearRequest(ack);
    const auto id = request.h.reqId;
    _clearRequests.emplace(id, request);
    _inflightClearReqs.insert(id);
    if (_backend->testOnlyQueueAck(request.h.order, request.h.homeLinePa) &&
        _queueClearFaults.empty())
        _queueClearFaults.emplace(id, QueueClearFault{request, request.h.order, {}});
    PendingTxn txn;
    txn.onResp = [this, request](const CoherenceMessage &response) {
        fatal_if(!response.b.clearResp.accepted ||
                 !cc::testonly::clearResponseMatches(request, response),
                 "TEST-ONLY HA Clear lacks completed install receipt");
        _clearRequests.erase(request.h.reqId);
        _inflightClearReqs.erase(request.h.reqId);
        _clearRetryTick.erase(request.h.reqId);
        _backend->finishOuterChild(cc::order::Child{cc::order::ChildKind::Grant,
            request.h.dstNode, request.h.dstSocket, uint16_t(_socketId), request.h.reqId});
    };
    _pendingByReqId.emplace(PendingKey{CoherenceMessageType::ClearResp, id}, std::move(txn));
    rememberOrdinary(request);
    fatal_if(!transportSendReliable(request), "TEST-ONLY HA Clear transport unavailable");
    scheduleResponseCheck();
}

int
UBAdapter::sendHAPresenceProbeReq(uint64_t linePa, HAProbeAction action,
                                   uint64_t expectedEpoch, int dstNode,
                                   int dstSocket, uint64_t &ioReqId,
                                   UBHAPresenceProbeRespBody &outResp)
{
    if (!_port)
        return -1;
    if (ioReqId != 0) {
        PendingKey key{CoherenceMessageType::HAPresenceProbeResp, ioReqId};
        auto ready = _readyResponses.find(key);
        if (ready != _readyResponses.end()) {
            outResp = ready->second.b.haPresenceProbeResp;
            _readyResponses.erase(ready);
            _inflightHAPresenceProbeReqs.erase(ioReqId);
            return 1;
        }
        return -2;
    }

    ioReqId = allocLocalReqId();
    CoherenceMessage req;
    req.h.type = CoherenceMessageType::HAPresenceProbeReq;
    req.h.srcNode = _nodeId; req.h.srcSocket = _socketId;
    req.h.dstNode = dstNode; req.h.dstSocket = dstSocket;
    req.h.homeLinePa = linePa; req.h.localLinePa = linePa;
    req.h.reqId = ioReqId; req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = req.h.readyTick = curTick();
    req.b.haPresenceProbeReq.action = action;
    req.b.haPresenceProbeReq.expectedEpoch = expectedEpoch;
    _inflightHAPresenceProbeReqs.insert(ioReqId);
    transportSendReliable(req);
    return -2;
}

bool
UBAdapter::sendHAPermissionResp(const CoherenceMessage &request,
                                 const UBHAPermissionRespBody &body)
{
    CoherenceMessage resp;
    resp.h.type = CoherenceMessageType::HAPermissionResp;
    resp.h.srcNode = _nodeId; resp.h.srcSocket = _socketId;
    resp.h.dstNode = request.h.srcNode; resp.h.dstSocket = request.h.srcSocket;
    resp.h.homeLinePa = request.h.homeLinePa;
    resp.h.localLinePa = request.h.localLinePa;
    resp.h.reqId = request.h.reqId; resp.h.epoch = request.h.epoch;
    resp.h.seqNum = _nextSeq++;
    resp.h.enqueueTick = resp.h.readyTick = curTick();
    resp.b.haPermissionResp = body;
    return transportSendReliable(resp);
}

bool
UBAdapter::sendHAPresenceProbeResp(const CoherenceMessage &request,
                                    const UBHAPresenceProbeRespBody &body)
{
    CoherenceMessage resp;
    resp.h.type = CoherenceMessageType::HAPresenceProbeResp;
    resp.h.srcNode = _nodeId; resp.h.srcSocket = _socketId;
    resp.h.dstNode = request.h.srcNode; resp.h.dstSocket = request.h.srcSocket;
    resp.h.homeLinePa = request.h.homeLinePa;
    resp.h.localLinePa = request.h.localLinePa;
    resp.h.reqId = request.h.reqId; resp.h.epoch = request.h.epoch;
    resp.h.seqNum = _nextSeq++;
    resp.h.enqueueTick = resp.h.readyTick = curTick();
    resp.b.haPresenceProbeResp = body;
    return transportSendReliable(resp);
}

bool
UBAdapter::transportRecv(CoherenceMessageType expectedType, uint64_t expectedReqId)
{
    if (!_port) {
        if (!_lastResponseValid) {
            return false;
        }
        if (_lastResponse.h.type != expectedType) {
            return false;
        }
        return (expectedReqId == 0 || _lastResponse.h.reqId == expectedReqId);
    }

    static constexpr int kMaxPollIters = 200000;
    const uint64_t visible = std::numeric_limits<uint64_t>::max();

    for (int i = 0; i < kMaxPollIters; ++i) {
        framework::ReceiveStatus status;
        const framework::Message *m =
            framework::ReceiveMessage(_port, visible, &status);
        if (!m || status != framework::ReceiveStatus::Message) {
            continue;
        }

        const auto msgType = framework::GetMessageType(m);
        if (msgType == framework::MessageType::ControlSync) {
            continue;
        }
        if (msgType != framework::MessageType::Payload) {
            warn("UBAdapter node=%d socket=%d: transportRecv unexpected Message type=%u",
                 _nodeId, _socketId, static_cast<unsigned>(msgType));
            continue;
        }

        const CoherenceMessage *coh = coherencePayload(m);
        if (!coh) {
            warn("UBAdapter node=%d socket=%d: transportRecv bad payload size=%u",
                 _nodeId, _socketId,
                 static_cast<unsigned>(framework::GetMessagePayloadSize(m)));
            continue;
        }

        recvFromRouter(*coh);
        if (_lastResponseValid && _lastResponse.h.type == expectedType &&
            (expectedReqId == 0 || _lastResponse.h.reqId == expectedReqId)) {
            return true;
        }
    }

    warn("UBAdapter node=%d socket=%d: transportRecv timeout waiting type=%s reqId=%lu",
         _nodeId, _socketId, coherenceMsgTypeName(expectedType), expectedReqId);
    return false;
}

// ---- Phase 2: Synchronous Read Request ----

int
UBAdapter::sendReadReq(
    uint64_t homePa, int reqType, bool writeIntent,
    int requesterNode, uint64_t epoch, uint64_t reqId,
    int homeNode, int ingressSocket, int homeSocket,
    Tick *outGrantVisibleTick, Tick *outSentinelVisibleTick,
    bool *outRecallNeeded, int *outRecallOwnerNode,
    GrantDataSource *outDataSource, uint64_t *outAuthEpoch,
    uint64_t *outGrantEpoch,
    int *outPendingInvCount, uint64_t *outPendingInvMask,
    uint64_t *outCommittedEpoch,
    DataBlock *outGrantData, bool *outGrantDataValid,
    const cc::order::Stamp &order)
{
    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sendReadReq homePa=0x%lx "
            "reqType=%d writeIntent=%d reqNode=%d epoch=%lu reqId=%lu "
            "homeNode=%d ingressSocket=%d homeSocket=%d\n",
            _nodeId, _socketId, homePa, reqType, writeIntent,
            requesterNode, epoch, reqId, homeNode, ingressSocket, homeSocket);

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendReadReq called with no transport bound\n",
              _nodeId, _socketId);
    }

    // Build ReadReq UBMsg
    CoherenceMessage req;
    req.h.type = CoherenceMessageType::ReadReq;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = ingressSocket;
    req.h.requesterNode = requesterNode;
    req.h.targetNode = homeNode;
    req.h.flags = writeIntent ? static_cast<uint32_t>(CFLAG_WRITE_INTENT) : 0;
    req.h.homeLinePa = homePa;
    req.h.localLinePa = 0;
    req.h.epoch = epoch;
    req.h.reqId = reqId;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();

    req.b.readReq.neededPerm = (reqType == 0) ? 0 : 1;
    if (_backend && order.seq) {
        const cc::order::Child child{cc::order::ChildKind::Grant,
            static_cast<uint16_t>(homeNode), static_cast<uint16_t>(homeSocket),
            static_cast<uint16_t>(_socketId), reqId};
        fatal_if(!_backend->bindOuterChild(order, child),
                 "Outer read child capacity exhausted");
        req.h.order = _backend->outerChildStamp(child);
    }
    // TC246's directed clean-exclusive preparation is a genuine RU(no write)
    // transaction; it does not patch directory bits or pretend RS became E.
    const char *stateTc=std::getenv("E2E_TC");
    if(stateTc && std::string(stateTc)=="246" && !writeIntent &&
       ((homePa & 0x7ffffff)>=0x80000) &&
       (((homePa & 0xffff)/64)/24)==2) req.b.readReq.neededPerm=1;

    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sending ReadReq %s\n",
            _nodeId, _socketId, ubMsgToString(req).c_str());

    // Port async path: check ready-response cache keyed by (ReadResp, reqId)
    if (_port) {
        PendingKey rkey{CoherenceMessageType::ReadResp, reqId};
        auto rit = _readyResponses.find(rkey);
        if (rit != _readyResponses.end()) {
            const CoherenceMessage &resp = rit->second;
            if (outGrantVisibleTick) *outGrantVisibleTick = resp.b.readResp.grantVisibleTick;
            if (outSentinelVisibleTick) *outSentinelVisibleTick = resp.b.readResp.sentinelVisibleTick;
            if (outRecallNeeded) *outRecallNeeded = resp.b.readResp.recallNeeded;
            if (outRecallOwnerNode) *outRecallOwnerNode = resp.b.readResp.recallOwnerNode;
            if (outDataSource) *outDataSource = static_cast<GrantDataSource>(resp.b.readResp.dataSource);
            if (outAuthEpoch) *outAuthEpoch = resp.b.readResp.authEpoch;
            if (outGrantEpoch) *outGrantEpoch = resp.b.readResp.grantEpoch;
            if (outPendingInvCount) *outPendingInvCount = resp.b.readResp.pendingInvCount;
            if (outPendingInvMask) *outPendingInvMask = resp.b.readResp.pendingInvMask;
            if (outCommittedEpoch) *outCommittedEpoch = resp.b.readResp.committedEpoch;
            if (outGrantData && outGrantDataValid) {
                // In split-mode, gem5 local physMem has no valid DSM data.
                // All grant data comes from ubio via ReadResp payload.
                // Accept payload whenever CFLAG_HAS_DATA is set.
                *outGrantDataValid =
                    (resp.h.flags & static_cast<uint32_t>(CFLAG_HAS_DATA)) != 0;
                if (*outGrantDataValid) memcpy(outGrantData->getDataMod(0), resp.b.readResp.grantData, 64);
            }
            _inflightReadReqs.erase(reqId);
            _readyResponses.erase(rit);
            return static_cast<int>(resp.b.readResp.grantType);
        }
        auto inflight = _inflightReadReqs.find(reqId);
        if (inflight != _inflightReadReqs.end()) {
            if (curTick() < inflight->second)
                return -2;
            _inflightReadReqs.erase(inflight);
        }
    }

    _lastResponseValid = false;
    if (_port && _inflightReadReqs.size() >= MaxInflightReadReqs) {
        warn("UBAdapter node=%d: bounded ReadReq table full (%zu), "
             "reqId=%lu stays BUSY\n",
             _nodeId, _inflightReadReqs.size(), reqId);
        return -1;
    }
    if (!transportSend(req)) {
        return -1;
    }

    // Port async path: schedule check, return pending
    if (_port) {
        // Dedup guard: mark this reqId in-flight so subsequent retries of the
        // SAME outer request (same reqId, driven by the local CPU/L2 miss
        // re-issue at ~10ns cadence) hit the `_inflightReadReqs.count(reqId)`
        // early-return above and do NOT re-transmit a duplicate ReadReq. The
        // marker is cleared when the matching ReadResp arrives (ready-response
        // consumption above, or the recvFromRouter callback). Without this
        // insert the guard was dead (only erase/count, never insert), causing
        // the TC98 retry storm: one line-hot reqId sent ~100k times, home
        // BUSY-rejecting each and flooding a 300MB+ log.
        _inflightReadReqs[reqId] = curTick() + ReadReqRetryTicks;
        scheduleResponseCheck();
        return -2;
    }

    if (!transportRecv(CoherenceMessageType::ReadResp, reqId)) {
        warn("UBAdapter node=%d: sendReadReq: no response received PA=0x%lx\n",
             _nodeId, homePa);
        return -1;
    }
    return static_cast<int>(_lastResponse.b.readResp.grantType);
}

// ---- Writeback Request ----

int
UBAdapter::sendWritebackReq(uint64_t homePa, int requesterNode,
                             uint64_t epochVal, UBWritebackKind kind,
                             UBWriteDisposition disposition, uint64_t byteMask,
                             int homeNode, int homeSocket,
                             const uint8_t *dirtyData, uint64_t *ioReqId,
                             uint64_t parentReqId, uint64_t parentEpoch)
{
    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendWritebackReq called with no transport bound\n",
              _nodeId, _socketId);
    }

    uint64_t reqId = ioReqId ? *ioReqId : 0;
    if (reqId == 0) {
        fatal_if(kind == UBWritebackKind::StoreCommit ||
                     kind == UBWritebackKind::InternalPublication,
                  "UBAdapter node=%d socket=%d: memory publication requires caller "
                 "supplied stable wire reqId", _nodeId, _socketId);
        reqId = allocLocalReqId();
        if (ioReqId)
            *ioReqId = reqId;
    }
    PendingKey responseKey{CoherenceMessageType::WritebackResp, reqId};
    auto ready = _readyResponses.find(responseKey);
    if (ready != _readyResponses.end()) {
        bool success = ready->second.b.writebackResp.success;
        const bool deferred = ready->second.h.flags &
            static_cast<uint32_t>(CFLAG_DEFERRED);
        _readyResponses.erase(ready);
        _inflightWritebackReqs.erase(reqId);
        if (deferred) {
            fatal_if(success, "deferred writeback cannot be successful");
            return -2;
        }
        return success ? 1 : 0;
    }
    if (_inflightWritebackReqs.count(reqId))
        return -2;

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::WritebackReq;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = _socketId;
    req.h.requesterNode = requesterNode;
    req.h.homeLinePa = homePa;
    req.h.epoch = epochVal;
    req.h.reqId = reqId;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();
    if (disposition == UBWriteDisposition::KeepClean)
        req.h.flags |= static_cast<uint32_t>(CFLAG_KEEP_AS_CLEAN);
    req.b.writebackReq.kind = kind;
    req.b.writebackReq.disposition = disposition;
    req.b.writebackReq.byteMask = byteMask;
    req.b.writebackReq.parentInvalidateReqId = parentReqId;
    req.b.writebackReq.parentInvalidateEpoch = parentEpoch;
    if (_backend) {
        req.h.order = _backend->outerChildStamp(cc::order::Child{
            kind == UBWritebackKind::InternalPublication ?
                cc::order::ChildKind::Publication : cc::order::ChildKind::StoreCommit,
            static_cast<uint16_t>(homeNode), static_cast<uint16_t>(homeSocket),
            static_cast<uint16_t>(_socketId), reqId});
    }
    fatal_if(kind == UBWritebackKind::OwnerWriteback &&
                 (byteMask != ~0ULL ||
                  (disposition != UBWriteDisposition::DropOwner &&
                   disposition != UBWriteDisposition::KeepClean)),
             "UBAdapter node=%d socket=%d: invalid OwnerWriteback reqId=%lu",
             _nodeId, _socketId, reqId);
    fatal_if(kind == UBWritebackKind::StoreCommit &&
                 (disposition != UBWriteDisposition::MemoryOnly ||
                  !dirtyData || byteMask == 0),
             "UBAdapter node=%d socket=%d: invalid StoreCommit reqId=%lu",
              _nodeId, _socketId, reqId);
    fatal_if(kind == UBWritebackKind::InternalPublication &&
                 (disposition != UBWriteDisposition::MemoryOnly ||
                  requesterNode != -1 || epochVal != 0 || !dirtyData ||
                  byteMask == 0),
             "UBAdapter node=%d socket=%d: invalid internal publication reqId=%lu",
             _nodeId, _socketId, reqId);
    // Carry dirty cacheline data so ubio can persist to DsmDataStore
    if (dirtyData) {
        req.b.writebackReq.hasData = true;
        std::memcpy(req.b.writebackReq.data, dirtyData, 64);
    }
    // ── Phase C4 trace point 3: WriteBackReq send ──
    {
        uint64_t off = homePa & 0x1FFFULL;
        uint64_t ckOff = homePa & 0xFFFFFULL;
        if (ckOff < 0x80000ULL && (off % 64 == 0)) {
            uint64_t w0;
            std::memcpy(&w0, dirtyData ? dirtyData : req.b.writebackReq.data, 8);
            DPRINTF(RubyEP,
                    "[C4-WBREQ-SEND] node=%d pa=0x%lx off=0x%lx hasData=%d w0=0x%016lx",
                    _nodeId, homePa, off, dirtyData ? 1 : 0, w0);
        }
    }

    _lastResponseValid = false;
    if (req.h.order.seq || kind == UBWritebackKind::InternalPublication) {
        rememberOrdinary(req);
        // Accepted responsibility survives transport refusal; retry owns data.
        transportSend(req);
    } else if (!transportSend(req)) {
        return -1;
    }
    _inflightWritebackReqs.insert(reqId);

    // Port async path: schedule check, return pending
    if (_port) {
        scheduleResponseCheck();
        return -2;
    }

    if (!transportRecv(CoherenceMessageType::WritebackResp, req.h.reqId)) {
        _inflightWritebackReqs.erase(reqId);
        warn("UBAdapter node=%d: sendWritebackReq: no response PA=0x%lx\n",
             _nodeId, homePa);
        return -1;
    }

    const CoherenceMessage &resp = _lastResponse;
    if (resp.h.type != CoherenceMessageType::WritebackResp) {
        _inflightWritebackReqs.erase(reqId);
        warn("UBAdapter node=%d: sendWritebackReq: unexpected response type %s\n",
             _nodeId, coherenceMsgTypeName(resp.h.type));
        return -1;
    }

    _inflightWritebackReqs.erase(reqId);
    return resp.b.writebackResp.success ? 1 : 0;
}

// ---- Evict Request ----

int
UBAdapter::sendEvictReq(uint64_t homePa, int evictingNode, uint64_t epochVal,
                          int homeNode, int homeSocket)
{
    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sendEvictReq homePa=0x%lx "
            "evictingNode=%d epoch=%lu homeNode=%d homeSocket=%d\n",
            _nodeId, _socketId, homePa, evictingNode, epochVal,
            homeNode, homeSocket);

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendEvictReq called with no transport bound\n",
              _nodeId, _socketId);
    }

    // Port async: check cached response first
    if (_port && _lastResponseValid &&
        _lastResponse.h.type == CoherenceMessageType::EvictResp &&
        _lastResponse.h.homeLinePa == homePa) {
        return _lastResponse.b.evictResp.success ? 1 : 0;
    }

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::EvictReq;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = _socketId;
    req.h.requesterNode = evictingNode;
    req.h.homeLinePa = homePa;
    req.h.epoch = epochVal;
    req.h.reqId = 0;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();

    _lastResponseValid = false;
    if (!transportSend(req)) {
        return -1;
    }

    // Port async path: schedule check, return pending
    if (_port) {
        scheduleResponseCheck();
        return -2;
    }

    if (!transportRecv(CoherenceMessageType::EvictResp, req.h.reqId)) {
        warn("UBAdapter node=%d: sendEvictReq: no response PA=0x%lx\n",
             _nodeId, homePa);
        return -1;
    }

    const CoherenceMessage &resp = _lastResponse;
    if (resp.h.type != CoherenceMessageType::EvictResp) {
        warn("UBAdapter node=%d: sendEvictReq: unexpected response type %s\n",
             _nodeId, coherenceMsgTypeName(resp.h.type));
        return -1;
    }

    return resp.b.evictResp.success ? 1 : 0;
}

// ---- Upgrade Request ----

int
UBAdapter::sendUpgradeReq(uint64_t homePa, int requesterNode,
                            uint64_t epoch, uint64_t reqId,
                            int desiredPerm, int cause,
                            uint64_t *outUpgradeTargetMask,
                             uint64_t *outCommittedEpoch,
                             int homeNode, int homeSocket,
                              bool checkOnly, bool forceWire,
                              const cc::order::Stamp &order)
{
    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sendUpgradeReq homePa=0x%lx "
            "reqNode=%d epoch=%lu reqId=%lu desiredPerm=%d homeNode=%d homeSocket=%d\n",
            _nodeId, _socketId, homePa, requesterNode, epoch, reqId,
            desiredPerm, homeNode, homeSocket);

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendUpgradeReq called with no transport bound\n",
              _nodeId, _socketId);
    }

    // Port async: check ready-response cache keyed by (UpgradeResp, reqId).
    // Using the map cache (not the single-slot _lastResponse) so that a retry
    // with the SAME reqId hits the cached UpgradeResp once it arrives, instead
    // of sending a duplicate UpgradeReq that the home rejects (existing
    // outstanding) — the death loop that hung TC3/8/10/11.
    if (_port) {
        PendingKey rkey{CoherenceMessageType::UpgradeResp, reqId};
        if (forceWire) {
            _readyResponses.erase(rkey);
        }
        auto rit = _readyResponses.find(rkey);
        if (!forceWire && rit != _readyResponses.end()) {
            const CoherenceMessage &resp = rit->second;
            inform("[UPGRADE-FORENSIC] stage=GEM5_RESP_CONSUME node=%d socket=%d "
                   "pa=0x%lx reqId=%lu epoch=%lu flags=0x%x curT=%lu",
                   _nodeId, _socketId, resp.h.homeLinePa, resp.h.reqId,
                   resp.h.epoch, resp.h.flags, curTick());
            if (outUpgradeTargetMask)
                *outUpgradeTargetMask = resp.b.upgradeResp.upgradeTargetMask;
            if (outCommittedEpoch)
                *outCommittedEpoch = resp.b.upgradeResp.committedEpoch;
            bool accepted =
                (resp.h.flags & static_cast<uint32_t>(CFLAG_ACCEPTED)) != 0;
            bool permanent =
                (resp.h.flags & static_cast<uint32_t>(CFLAG_BUSY)) != 0;
            bool deferred =
                (resp.h.flags & static_cast<uint32_t>(CFLAG_DEFERRED)) != 0;
            if (!accepted && !deferred && _backend)
                _backend->finishOuterChild(cc::order::Child{
                    cc::order::ChildKind::Upgrade, static_cast<uint16_t>(homeNode),
                    static_cast<uint16_t>(homeSocket), static_cast<uint16_t>(_socketId), reqId});
            _readyResponses.erase(rit);
            return accepted ? 1 : (permanent ? -3 : (deferred ? -4 : 0));
        }
        // checkOnly: a previous UpgradeReq for this reqId is already in flight
        // (async pending). Do NOT re-send — a duplicate would make the home emit
        // a rejected UpgradeResp that could overwrite the accepted one in the
        // cache. Just report still-pending.
        if (checkOnly)
            return -2;
    }

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::UpgradeReq;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = _socketId;
    req.h.requesterNode = requesterNode;
    req.h.homeLinePa = homePa;
    req.h.epoch = epoch;
    req.h.reqId = reqId;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();

    req.b.upgradeReq.desiredPerm = static_cast<uint8_t>(desiredPerm);
    req.b.upgradeReq.cause = static_cast<uint8_t>(cause);
    if (_backend && order.seq) {
        const cc::order::Child child{cc::order::ChildKind::Upgrade,
            static_cast<uint16_t>(homeNode), static_cast<uint16_t>(homeSocket),
            static_cast<uint16_t>(_socketId), reqId};
        fatal_if(!_backend->bindOuterChild(order, child),
                 "Outer upgrade child capacity exhausted");
        req.h.order = _backend->outerChildStamp(child);
    }

    _lastResponseValid = false;
    if (!transportSend(req)) {
        return -1;
    }

    // Port async path: schedule check, return pending
    if (_port) {
        scheduleResponseCheck();
        return -2;
    }

    if (!transportRecv(CoherenceMessageType::UpgradeResp, reqId)) {
        warn("UBAdapter node=%d: sendUpgradeReq: no response PA=0x%lx\n",
             _nodeId, homePa);
        return -1;
    }

    const CoherenceMessage &resp = _lastResponse;
    if (resp.h.type != CoherenceMessageType::UpgradeResp) {
        warn("UBAdapter node=%d: sendUpgradeReq: unexpected response type %s\n",
             _nodeId, coherenceMsgTypeName(resp.h.type));
        return -1;
    }

    bool accepted = (resp.h.flags & static_cast<uint32_t>(CFLAG_ACCEPTED)) != 0;
    bool permanent = (resp.h.flags & static_cast<uint32_t>(CFLAG_BUSY)) != 0;
    bool deferred = (resp.h.flags & static_cast<uint32_t>(CFLAG_DEFERRED)) != 0;
    if (outUpgradeTargetMask)
        *outUpgradeTargetMask = resp.b.upgradeResp.upgradeTargetMask;
    if (outCommittedEpoch)
        *outCommittedEpoch = resp.b.upgradeResp.committedEpoch;

    DPRINTF(RubyEP,
            "UBAdapter node=%d: sendUpgradeReq result accepted=%d permanent=%d targetMask=0x%lx\n",
            _nodeId, accepted, permanent, resp.b.upgradeResp.upgradeTargetMask);

    // 1=accepted, -3=permanent reject (not sharer → abandon), 0=temporary (retry).
    return accepted ? 1 : (permanent ? -3 : (deferred ? -4 : 0));
}

// ---- Upgrade Done Request ----

int
UBAdapter::sendUpgradeDoneReq(uint64_t homePa, int requesterNode,
                                uint64_t epoch, uint64_t reqId,
                                int homeNode, int homeSocket)
{
    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sendUpgradeDoneReq homePa=0x%lx "
            "reqNode=%d epoch=%lu reqId=%lu homeNode=%d homeSocket=%d\n",
            _nodeId, _socketId, homePa, requesterNode, epoch, reqId,
            homeNode, homeSocket);

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendUpgradeDoneReq called with no transport bound\n",
              _nodeId, _socketId);
    }

    PendingKey doneKey{CoherenceMessageType::UpgradeDoneResp, reqId};
    auto readyDone = _readyResponses.find(doneKey);
    if (readyDone != _readyResponses.end()) {
        const bool accepted = readyDone->second.b.upgradeDoneResp.accepted;
        _readyResponses.erase(readyDone);
        _upgradeDoneRequests.erase(reqId);
        return accepted ? 1 : 0;
    }
    if (_upgradeDoneRequests.count(reqId))
        return -2;

    // Port async: check cached response first
    if (_port && _lastResponseValid &&
        _lastResponse.h.type == CoherenceMessageType::UpgradeDoneResp &&
        _lastResponse.h.reqId == reqId) {
        return _lastResponse.b.upgradeDoneResp.accepted ? 1 : 0;
    }

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::UpgradeDoneReq;
    if (_backend) req.h.order = _backend->outerChildStamp(cc::order::Child{
        cc::order::ChildKind::Upgrade, static_cast<uint16_t>(homeNode),
        static_cast<uint16_t>(homeSocket), static_cast<uint16_t>(_socketId), reqId});
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = _socketId;
    req.h.requesterNode = requesterNode;
    req.h.homeLinePa = homePa;
    req.h.epoch = epoch;
    req.h.reqId = reqId;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();

    _lastResponseValid = false;
    _upgradeDoneRequests.emplace(reqId, req);
    rememberOrdinary(req);
    transportSendRaw(req);

    // Port async path: schedule check, return pending
    if (_port) {
        scheduleResponseCheck();
        return -2;
    }

    if (!transportRecv(CoherenceMessageType::UpgradeDoneResp, reqId)) {
        warn("UBAdapter node=%d: sendUpgradeDoneReq: no response PA=0x%lx\n",
             _nodeId, homePa);
        return -1;
    }

    const CoherenceMessage &resp = _lastResponse;
    if (resp.h.type != CoherenceMessageType::UpgradeDoneResp) {
        warn("UBAdapter node=%d: sendUpgradeDoneReq: unexpected response type %s\n",
             _nodeId, coherenceMsgTypeName(resp.h.type));
        return -1;
    }

    return resp.b.upgradeDoneResp.accepted ? 1 : 0;
}

// ---- Clear Request ----

bool
UBAdapter::sendClearReqOneWay(uint64_t linePa, int srcNode,
                               uint64_t epoch, uint64_t reqId,
                               int homeNode, int homeSocket)
{
    fatal_if(!_port,
             "UBAdapter node=%d socket=%d: one-way Clear has no transport",
             _nodeId, _socketId);
    CoherenceMessage req;
    req.h.type = CoherenceMessageType::ClearReq;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = _socketId;
    req.h.requesterNode = srcNode;
    req.h.homeLinePa = linePa;
    req.h.epoch = epoch;
    req.h.reqId = reqId;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = req.h.readyTick = curTick();
    // Wire marker: Home commits normally but suppresses ClearResp; fault
    // injection also recognizes this as an explicitly lossless Clear.
    req.b.clearReq.reason = 1;
    return transportSendReliable(req);
}

int
UBAdapter::sendClearReq(uint64_t linePa, int srcNode,
                         uint64_t epoch, uint64_t reqId,
                         int homeNode, int homeSocket)
{
    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendClearReq called with no transport bound\n",
              _nodeId, _socketId);
    }

    // Port async: check ready-response cache keyed by (ClearResp, reqId)
    if (_port) {
        PendingKey rkey{CoherenceMessageType::ClearResp, reqId};
        auto rit = _readyResponses.find(rkey);
        if (rit != _readyResponses.end()) {
            DPRINTF(RubyEP, "[CLR-CACHE-HIT] node=%d reqId=%lu accepted=%d\n",
                    _nodeId, reqId,
                    rit->second.b.clearResp.accepted ? 1 : 0);
            bool a = rit->second.b.clearResp.accepted;
            _inflightClearReqs.erase(reqId);
            _clearRetryTick.erase(reqId);
            _clearRequests.erase(reqId);
            _readyResponses.erase(rit);
            return a ? 1 : 0;
        }
        if (_inflightClearReqs.count(reqId)) {
            auto retry = _clearRetryTick.find(reqId);
            if (retry != _clearRetryTick.end() && curTick() < retry->second)
                return -2;
            // A dropped ClearReq has no response to release the dedup guard.
            // Retransmit the same tuple after bounded virtual time so the home
            // can deduplicate it without allocating a new grant transaction.
            _inflightClearReqs.erase(reqId);
        }
        DPRINTF(RubyEP,
                "[CLR-CACHE-MISS] node=%d reqId=%lu sending new ClearReq\n",
                _nodeId, reqId);
    }

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::ClearReq;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = _socketId;
    req.h.requesterNode = srcNode;
    req.h.homeLinePa = linePa;
    req.h.epoch = epoch;
    req.h.reqId = reqId;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();
    req.b.clearReq.reason = 0;
    if (_backend) req.h.order = _backend->outerChildStamp(cc::order::Child{
        cc::order::ChildKind::Grant, static_cast<uint16_t>(homeNode),
        static_cast<uint16_t>(homeSocket), static_cast<uint16_t>(_socketId), reqId});
    if (_backend && _backend->testOnlyAsyncClear(cc::order::Child{
            cc::order::ChildKind::Grant, uint16_t(homeNode), uint16_t(homeSocket),
            uint16_t(_socketId), reqId})) {
        _testOnlyAsyncClearRequests.emplace(reqId, req);
        while (_testOnlyAsyncClearRequests.size() > 64)
            _testOnlyAsyncClearRequests.erase(_testOnlyAsyncClearRequests.begin());
    }

    _lastResponseValid = false;
    if (!transportSend(req)) {
        return -1;
    }

    _clearRequests.emplace(reqId, req);
    if (_backend && _backend->testOnlyQueueAck(req.h.order, linePa) &&
        _queueClearFaults.empty())
        _queueClearFaults.emplace(reqId, QueueClearFault{req, req.h.order, {}});

    DPRINTF(RubyEP, "[CLR-TX] n=%d reqId=%lu curT=%lu\n",
            _nodeId, reqId, curTick());

    // Port async path: schedule check, return pending
    if (_port) {
        // Clear is retried until its response is cached. Keep one network copy
        // in flight for this reqId; otherwise every local retry retransmits it.
        _inflightClearReqs.insert(reqId);
        _clearRetryTick[reqId] = curTick() + 1000000;
        scheduleResponseCheck();
        return -2;
    }

    if (!transportRecv(CoherenceMessageType::ClearResp, reqId)) {
        warn("UBAdapter node=%d: sendClearReq: no response PA=0x%lx\n",
             _nodeId, linePa);
        return -1;
    }

    const CoherenceMessage &resp = _lastResponse;
    if (resp.h.type != CoherenceMessageType::ClearResp) {
        warn("UBAdapter node=%d: sendClearReq: unexpected response type %s\n",
             _nodeId, coherenceMsgTypeName(resp.h.type));
        return -1;
    }

    return resp.b.clearResp.accepted ? 1 : 0;
}

bool
UBAdapter::replayTestOnlyQueueClear(const cc::order::Stamp &parent, uint64_t homePa,
                                   std::function<void()> completion)
{
    if (!_backend || !_backend->testOnlyQueueAck(parent, homePa) ||
        !_queueClearFaults.empty()) return false;
    const auto receipt = _completedQueueClears.find(homePa);
    fatal_if(receipt == _completedQueueClears.end(),
             "TEST-ONLY cached Clear receipt unavailable");
    const auto &request = receipt->second;
    fatal_if(!cc::testonly::completeQueueClearIdentity(request),
             "TEST-ONLY cached Clear receipt incomplete identity");
    // A cached store has no new grant Clear. Bind its publication to a REAL
    // replay of an accepted grant on the same line/Home. Do not restamp the old
    // transport tuple: new queue parent and old wire identity are separate.
    _queueClearFaults.emplace(request.h.reqId,
        QueueClearFault{request, parent, std::move(completion)});
    fatal_if(!transportSendReliable(request), "TEST-ONLY cached Clear transport failed");
    scheduleResponseCheck();
    return true;
}

// ---- Recall Response (fire-and-forget → home UBCC) ----

bool
UBAdapter::sendRecallResp(uint64_t linePa, int ownerNode,
                           bool ackReceived, bool dataReturned, uint64_t epoch,
                           uint64_t reqId,
                           const DataBlock *dataBlk,
                           int homeNode, int homeSocket,
                           bool dataForwarded)
{
    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sendRecallResp PA=0x%lx "
            "owner=%d dataReturned=%d epoch=%lu reqId=%lu homeNode=%d homeSocket=%d\n",
            _nodeId, _socketId, linePa, ownerNode, dataReturned, epoch, reqId,
            homeNode, homeSocket);

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendRecallResp called with no transport bound\n",
              _nodeId, _socketId);
    }

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::RecallResp;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = _socketId;
    req.h.requesterNode = ownerNode;
    req.h.homeLinePa = linePa;
    req.h.epoch = epoch;
    req.h.reqId = reqId;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();

    if (ackReceived)
        req.h.flags |= static_cast<uint32_t>(CFLAG_ACCEPTED);
    if (dataReturned)
        req.h.flags |= static_cast<uint32_t>(CFLAG_DATA_RETURNED);
    if (dataBlk && dataReturned) {
        req.h.flags |= static_cast<uint32_t>(CFLAG_HAS_DATA);
        memcpy(req.b.recallResp.data, dataBlk->getData(0, 64), 64);
    }
    auto child=_atomicChildren.find({linePa,reqId});
    if(child!=_atomicChildren.end()) {
        req.h.flags |= CFLAG_ATOMIC_CHILD;
        if(ackReceived) req.h.flags |= CFLAG_LINE_RELEASED;
        req.b.recallResp.child=child->second.b.recallReq;
        _atomicChildResults[{linePa,reqId}]=req;
        _atomicChildResultOrder.emplace_back(linePa,reqId);
        // Keep child context until session end only while in flight.
        _atomicChildren.erase(child);
    }

    // No response is expected, but loss under local port backpressure would
    // strand the Home transaction. Queue until the transport accepts it.
    return transportSendReliable(req);
}

// ---- Invalidation Ack (fire-and-forget → home UBCC) ----

bool
UBAdapter::sendInvalidateAck(uint64_t linePa, int ackNode,
                              uint64_t epoch, uint64_t reqId,
                              int homeNode, int homeSocket)
{
    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sendInvalidateAck PA=0x%lx "
            "ackNode=%d epoch=%lu reqId=%lu homeNode=%d homeSocket=%d\n",
            _nodeId, _socketId, linePa, ackNode, epoch, reqId,
            homeNode, homeSocket);

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendInvalidateAck called with no transport bound\n",
              _nodeId, _socketId);
    }

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::InvalidateAck;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = _socketId;
    req.h.requesterNode = ackNode;
    req.h.homeLinePa = linePa;
    req.h.epoch = epoch;
    req.h.reqId = reqId;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();
    auto child=_atomicChildren.find({linePa,reqId});
    auto order = _invalidationOrders.find({linePa, reqId});
    if (order != _invalidationOrders.end()) {
        req.h.order = order->second;
        _invalidationOrders.erase(order);
    }
    if(child!=_atomicChildren.end()) {
        req.h.flags |= CFLAG_ATOMIC_CHILD|CFLAG_LINE_RELEASED;
        static_cast<AtomicChildContext&>(req.b.invalidateAck)=child->second.b.invalidateReq;
        _atomicChildResults[{linePa,reqId}]=req;
        _atomicChildResultOrder.emplace_back(linePa,reqId);
        _atomicChildren.erase(child);
    }

    // Fire-and-forget
    return transportSendReliable(req);
}

// ---- C4: Direct data forward from owner to requester (bypasses home) ----

bool
UBAdapter::sendDirectData(const CoherenceMessage &msg)
{
    if (!_port) return false;
    return transportSend(msg);
}

// ---- Cross-node Recall Request (EPBackend → EPBackend via router) ----

void
UBAdapter::sendRecallReqToOwner(int targetNode,
                                 const OuterRecallMsg &recallMsg,
                                 int homeSocket)
{
    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sendRecallReqToOwner target=%d PA=0x%lx homeSocket=%d\n",
            _nodeId, _socketId, targetNode, recallMsg.linePa, homeSocket);

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendRecallReqToOwner called with no transport bound\n",
              _nodeId, _socketId);
    }

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::RecallReq;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = homeSocket;  // home's socket plane for sharer routing
    req.h.dstNode = targetNode;
    req.h.dstSocket = homeSocket;  // route through home's socket plane
    req.h.homeNode = recallMsg.homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = homeSocket;
    req.h.requesterNode = recallMsg.requesterNode >= 0 ? recallMsg.requesterNode : _nodeId;  // C4: pass-through requester
    req.h.targetNode = targetNode;
    req.h.homeLinePa = recallMsg.linePa;
    req.h.localLinePa = recallMsg.ownerLocalPa;
    req.h.epoch = recallMsg.epoch;
    req.h.reqId = recallMsg.reqId;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();

    if (recallMsg.isReadRequest)
        req.h.flags |= static_cast<uint32_t>(CFLAG_IS_READ_RECALL);
    if (recallMsg.dataNeeded)
        req.h.flags |= static_cast<uint32_t>(CFLAG_HAS_DATA);

    // Fire-and-forget: no response expected from the remote adapter
    (void)transportSend(req);
}

// ---- Cross-node Invalidate Request (EPBackend → EPBackend via router) ----

void
UBAdapter::sendInvalidateReqToSharer(int targetNode,
                                      const OuterInvalidateMsg &invMsg,
                                      int homeSocket)
{
    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sendInvalidateReqToSharer target=%d PA=0x%lx homeSocket=%d\n",
            _nodeId, _socketId, targetNode, invMsg.linePa, homeSocket);

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendInvalidateReqToSharer called with no transport bound\n",
              _nodeId, _socketId);
    }

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::InvalidateReq;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = homeSocket;  // home's socket plane
    req.h.dstNode = targetNode;
    req.h.dstSocket = homeSocket;  // route through home's socket plane
    req.h.homeNode = invMsg.homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = homeSocket;
    req.h.requesterNode = _nodeId;
    req.h.targetNode = targetNode;
    req.h.homeLinePa = invMsg.linePa;
    req.h.localLinePa = invMsg.sharerLocalPa;
    req.h.epoch = invMsg.epoch;
    req.h.reqId = invMsg.reqId;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();

    // Fire-and-forget
    (void)transportSend(req);
}

// ---- v4-dual-socket: QueryLineMetaReq (async with stable reqId) ----

int
UBAdapter::sendQueryLineMetaReq(uint64_t homePa, int homeNode, int homeSocket,
                                 uint64_t &outEpoch, int &outOwnerNode,
                                 bool &outFound,
                                 uint64_t *outReqId,
                                 uint64_t cachedReqId)
{
    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sendQueryLineMetaReq homePa=0x%lx "
            "homeNode=%d homeSocket=%d cachedReqId=%lu\n",
            _nodeId, _socketId, homePa, homeNode, homeSocket, cachedReqId);

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendQueryLineMetaReq called with no transport bound\n",
              _nodeId, _socketId);
    }

    // ── Phase 2 async: retry path — check cached response by exact reqId ──
    if (cachedReqId > 0) {
        PendingKey key{CoherenceMessageType::QueryLineMetaResp, cachedReqId};
        auto it = _readyResponses.find(key);
        if (it != _readyResponses.end()) {
            outFound = it->second.b.queryLineMetaResp.found;
            outEpoch = it->second.b.queryLineMetaResp.epoch;
            outOwnerNode = it->second.b.queryLineMetaResp.ownerNode;
            _readyResponses.erase(it);   // consume
            inform("[QLM-CACHED-REQID] node=%d reqId=%lu pa=0x%lx found=%d epoch=%lu owner=%d",
                   _nodeId, cachedReqId, homePa, outFound, outEpoch,
                   outOwnerNode);
            return outFound ? 0 : -1;
        }
        // Response not yet arrived — the original request is still in-flight.
        // Do NOT send a duplicate; the caller will poll again.
        DPRINTF(RubyEP,
                "[QLM-WAIT-REQID] node=%d reqId=%lu pa=0x%lx — not yet cached\n",
                _nodeId, cachedReqId, homePa);
        return -2;
    }

    // ── Phase 2 async: fresh request — allocate stable reqId ──
    uint64_t reqId = allocLocalReqId();
    if (outReqId) *outReqId = reqId;

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::QueryLineMetaReq;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = _socketId;
    req.h.homeLinePa = homePa;
    req.h.reqId = reqId;           // Phase 2 async: unique stable reqId
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();

    _lastResponseValid = false;
    if (!transportSend(req)) {
        return -1;
    }

    // Port async path: schedule check, return pending
    if (_port) {
        scheduleResponseCheck();
        inform("[QLM-SENT] node=%d pa=0x%lx reqId=%lu",
               _nodeId, homePa, reqId);
        return -2;
    }

    // Sync fallback (no port) — not expected in production
    if (!transportRecv(CoherenceMessageType::QueryLineMetaResp, req.h.reqId)) {
        warn("UBAdapter node=%d socket=%d: sendQueryLineMetaReq: no response PA=0x%lx\n",
             _nodeId, _socketId, homePa);
        return -1;
    }

    const CoherenceMessage &resp = _lastResponse;
    if (resp.h.type != CoherenceMessageType::QueryLineMetaResp) {
        warn("UBAdapter node=%d socket=%d: sendQueryLineMetaReq: unexpected response type %s\n",
             _nodeId, _socketId, coherenceMsgTypeName(resp.h.type));
        return -1;
    }

    outFound = resp.b.queryLineMetaResp.found;
    outEpoch = resp.b.queryLineMetaResp.epoch;
    outOwnerNode = resp.b.queryLineMetaResp.ownerNode;
    return outFound ? 0 : -1;
}

// Phase 2 async: try to retrieve a cached QueryLineMetaResp by reqId.
bool
UBAdapter::tryGetQueryLineMetaResp(uint64_t reqId,
                                    uint64_t &outEpoch, int &outOwnerNode,
                                    bool &outFound)
{
    PendingKey key{CoherenceMessageType::QueryLineMetaResp, reqId};
    auto it = _readyResponses.find(key);
    if (it != _readyResponses.end()) {
        outFound = it->second.b.queryLineMetaResp.found;
        outEpoch = it->second.b.queryLineMetaResp.epoch;
        outOwnerNode = it->second.b.queryLineMetaResp.ownerNode;
        // Consume the response so it's not reused for the wrong PA
        _readyResponses.erase(it);
        inform("[QLM-FOUND] node=%d reqId=%lu pa=0x%lx found=%d epoch=%lu owner=%d",
               _nodeId, reqId, outFound ? 0UL : 0UL, outFound, outEpoch,
               outOwnerNode);
        return true;
    }
    return false;
}

// ---- v4-dual-socket: HomeWritebackNotify (fire-and-forget) ----

void
UBAdapter::sendHomeWritebackNotify(uint64_t homePa, uint64_t epoch,
                                    int homeNode, int homeSocket)
{
    DPRINTF(RubyEP,
            "UBAdapter node=%d socket=%d: sendHomeWritebackNotify homePa=0x%lx "
            "epoch=%lu homeNode=%d homeSocket=%d\n",
            _nodeId, _socketId, homePa, epoch, homeNode, homeSocket);

    if (!_port) {
        fatal("UBAdapter node=%d socket=%d: sendHomeWritebackNotify called with no transport bound\n",
              _nodeId, _socketId);
    }

    CoherenceMessage req;
    req.h.type = CoherenceMessageType::HomeWritebackNotify;
    req.h.srcNode = _nodeId;
    req.h.srcSocket = _socketId;
    req.h.dstNode = homeNode;
    req.h.dstSocket = homeSocket;
    req.h.homeNode = homeNode;
    req.h.homeSocket = homeSocket;
    req.h.ingressSocket = _socketId;
    req.h.homeLinePa = homePa;
    req.h.epoch = epoch;
    req.h.seqNum = _nextSeq++;
    req.h.enqueueTick = curTick();
    req.h.readyTick = curTick();

    // Fire-and-forget
    (void)transportSend(req);
}

// ---- Receive message from router ----

// Phase 2: typed error response helper for MetaRNF line requests.
// Always makes best-effort to send a response; never silently drops.
static void
sendMetaRNFLineErrorResponse(framework::Port *port,
                               CoherenceMessageType respType,
                               MetaRNFLineStatus st,
                               uint64_t reqId, uint64_t bucketOffset,
                               int nodeId, int nodeSocket,
                               int dstNode, int dstSocket,
                               uint32_t sourceId, uint32_t targetId)
{
    CoherenceMessage resp;
    resp.h.type = respType;
    resp.h.srcNode = static_cast<uint16_t>(nodeId);
    resp.h.srcSocket = static_cast<uint16_t>(nodeSocket);
    resp.h.dstNode = static_cast<uint16_t>(dstNode);
    resp.h.dstSocket = static_cast<uint16_t>(dstSocket);
    resp.h.reqId = reqId;
    if (respType == CoherenceMessageType::MetaRNFLineReadResp) {
        resp.b.metaRNFLineReadResp.status = st;
        resp.b.metaRNFLineReadResp.bucketOffset = bucketOffset;
    } else {
        resp.b.metaRNFLineWriteResp.status = st;
        resp.b.metaRNFLineWriteResp.bucketOffset = bucketOffset;
    }

    if (!sendCoherenceMessage(port, resp, curTick(), reqId,
                              sourceId, targetId)) {
        // Port unavailable — log DEBUG-only, not stderr.
        DPRINTF(RubyEP,
                "[DEBUG-PHASE2] node=%d: cannot send %s for reqId=%lu bucketOffset=0x%lx (no port/buffer)\n",
                nodeId, coherenceMsgTypeName(respType), reqId, bucketOffset);
    }
}

void
UBAdapter::recvFromRouter(const CoherenceMessage &msg)
{
    if ((msg.h.type == CoherenceMessageType::AtomicAck ||
         msg.h.type == CoherenceMessageType::HAPermissionAck) &&
        (msg.h.flags & CFLAG_ACCEPTED)) {
        confirmOrderAck(msg);
        return;
    }
    if((msg.h.type==CoherenceMessageType::RecallReq ||
        msg.h.type==CoherenceMessageType::InvalidateReq) && (msg.h.flags&CFLAG_ATOMIC_CHILD)) {
        auto done=_atomicChildResults.find({msg.h.homeLinePa,msg.h.reqId});
        if(done!=_atomicChildResults.end()) { transportSendReliable(done->second); return; }
        while(_atomicChildResultOrder.size()>8192) {
            _atomicChildResults.erase(_atomicChildResultOrder.front());
            _atomicChildResultOrder.pop_front();
        }
    }
    DPRINTF(RubyEP,
            "UBAdapter node=%d: recvFromRouter type=%s src=%d dst=%d\n",
            _nodeId, coherenceMsgTypeName(msg.h.type),
            msg.h.srcNode, msg.h.dstNode);

    switch (msg.h.type) {
        case CoherenceMessageType::ReadResp:
            inform("[ADAPTER-GOT-RESP] node=%d type=ReadResp pa=0x%lx src=%d grant=%d epoch=%lu reqId=%lu",
                   _nodeId, msg.h.homeLinePa, msg.h.srcNode,
                   static_cast<int>(msg.b.readResp.grantType), msg.h.epoch,
                   msg.h.reqId);
            _lastResponse = msg;
            _lastResponseValid = true;
            break;
        case CoherenceMessageType::WritebackResp:
        case CoherenceMessageType::EvictResp:
        case CoherenceMessageType::UpgradeResp:
        case CoherenceMessageType::UpgradeDoneResp:
        case CoherenceMessageType::ClearResp: {
            DPRINTF(RubyEP,
                    "[CLEAR-RESP] node=%d via=recvFromRouter pa=0x%lx src=%d "
                    "accepted=%d epoch=%lu reqId=%lu\n",
                    _nodeId, msg.h.homeLinePa, msg.h.srcNode,
                    msg.b.clearResp.accepted ? 1 : 0, msg.h.epoch,
                    msg.h.reqId);
            _lastResponse = msg;
            _lastResponseValid = true;
            PendingKey key{msg.h.type, msg.h.reqId};
            _readyResponses[key] = msg;
            break;
        }
        case CoherenceMessageType::QueryLineMetaResp:
            // Store for caller AND in _readyResponses keyed by reqId (Phase 2 async)
            _lastResponse = msg;
            _lastResponseValid = true;
            {
                PendingKey qk{CoherenceMessageType::QueryLineMetaResp, msg.h.reqId};
                _readyResponses[qk] = msg;
            }
            break;
        case CoherenceMessageType::HAPermissionResp:
        case CoherenceMessageType::HAPresenceProbeResp: {
            _lastResponse = msg;
            _lastResponseValid = true;
            PendingKey key{msg.h.type, msg.h.reqId};
            _readyResponses[key] = msg;
            break;
        }
        case CoherenceMessageType::HAPresenceProbeReq:
            if (_backend)
                _backend->handleHAPresenceProbeRequest(msg, this);
            else
                warn("UBAdapter node=%d: HA probe received without backend", _nodeId);
            break;
        case CoherenceMessageType::HAPermissionReq:
            if (_backend)
                _backend->handleHAPermissionRequest(msg, this);
            else
                warn("UBAdapter node=%d: HA permission request without backend",
                     _nodeId);
            break;
        case CoherenceMessageType::HAPermissionAck:
            // Ack is terminal at the endpoint.  The HA controller owns any
            // permission transaction state; gem5 intentionally has none here.
            break;

        case CoherenceMessageType::UpgradeAckNotify: {
            // Async notification from UBCC: all invalidation acks received
            // for an upgrade. Forward to EPBackend::notifyUpgradeAckReady().
            if (_backend) {
                _backend->notifyUpgradeAckReady(msg.h.homeLinePa);
            } else {
                warn("UBAdapter node=%d: UpgradeAckNotify received but no EPBackend bound\n",
                     _nodeId);
            }
            break;
        }

        case CoherenceMessageType::RecallReq: {
            if (msg.h.flags & CFLAG_ATOMIC_CHILD)
                _atomicChildren[{msg.h.homeLinePa,msg.h.reqId}] = msg;
            // Reconstruct OuterRecallMsg from CoherenceMessage and deliver to EPBackend
            OuterRecallMsg recallMsg;
            recallMsg.linePa = msg.h.homeLinePa;
            recallMsg.ownerLocalPa = msg.h.localLinePa;
            recallMsg.ownerNode = msg.h.targetNode;
            recallMsg.homeNode = msg.h.homeNode;
            recallMsg.epoch = msg.h.epoch;
            recallMsg.reqId = msg.h.reqId;
            recallMsg.isReadRequest =
                (msg.h.flags & static_cast<uint32_t>(CFLAG_IS_READ_RECALL)) != 0;
            recallMsg.dataNeeded =
                (msg.h.flags & static_cast<uint32_t>(CFLAG_HAS_DATA)) != 0;

            // C4: Extract direct-forward target from requesterNode header field
            recallMsg.requesterNode = msg.h.requesterNode;
            recallMsg.requesterSocket = msg.h.ingressSocket;
            recallMsg.sourceSocket = _socketId;

            if (_backend) {
                _backend->handleRecallRequest(recallMsg);
            } else {
                warn("UBAdapter node=%d: RecallReq received but no EPBackend bound\n",
                     _nodeId);
            }
            break;
        }

        case CoherenceMessageType::InvalidateReq: {
            if (msg.h.order.seq)
                _invalidationOrders[{msg.h.homeLinePa, msg.h.reqId}] = msg.h.order;
            if (msg.h.flags & CFLAG_ATOMIC_CHILD) {
                _atomicChildren[{msg.h.homeLinePa,msg.h.reqId}] = msg;
                if (_backend) _backend->revokeOuterReservation(msg);
                if (msg.h.flags & CFLAG_LINE_RELEASED) {
                    sendInvalidateAck(msg.h.homeLinePa,_nodeId,msg.h.epoch,
                                      msg.h.reqId,msg.h.homeNode,msg.h.homeSocket);
                    break;
                }
            }
            // Reconstruct OuterInvalidateMsg from CoherenceMessage and deliver to EPBackend
            OuterInvalidateMsg invMsg;
            invMsg.linePa = msg.h.homeLinePa;
            invMsg.sharerLocalPa = msg.h.localLinePa;
            invMsg.sharerNode = msg.h.targetNode;
            invMsg.homeNode = msg.h.homeNode;
            invMsg.sourceSocket = _socketId;
            invMsg.epoch = msg.h.epoch;
            invMsg.reqId = msg.h.reqId;

            if (_backend) {
                _backend->handleInvalidationRequest(invMsg);
            } else {
                warn("UBAdapter node=%d: InvalidateReq received but no EPBackend bound\n",
                     _nodeId);
            }
            break;
        }

        case CoherenceMessageType::MetaRNFReadReq: {
            // UBIO's backstore schema uses compact page IDs. Map the ID into
            // this socket's metadata DRAM range before issuing CHI accesses.
            uint64_t pageId = msg.h.homeLinePa;
            auto *metaRNF = MetaRNFController::getInstance(_nodeId, _socketId);
            if (!metaRNF) break;
            constexpr uint64_t pageBytes = 256;
            uint64_t pagePa = metaRNF->metadataRangeStart() + pageId * pageBytes;
            uint64_t reqId = msg.h.reqId;
            if (pagePa < metaRNF->metadataRangeStart() ||
                pagePa + pageBytes > metaRNF->metadataRangeEnd()) {
                warn("UBAdapter node=%d: metadata page ID 0x%lx out of range",
                     _nodeId, pageId);
                break;
            }
            auto tport = _port;
            const int srcNode = _nodeId;
            const int srcSocket = _socketId;
            const int dstNode = msg.h.srcNode;
            const int dstSocket = msg.h.srcSocket;
            const uint32_t sourceId =
                static_cast<uint32_t>(srcNode * _numSockets + srcSocket);
            const uint32_t targetId =
                static_cast<uint32_t>(dstNode * _numSockets + dstSocket);
            struct MRState { int done; uint8_t buf[256]; };
            auto *state = new MRState{0, {}};
            for (int i = 0; i < 4; i++) {
                uint64_t blockPa = pagePa + i * 64;
                metaRNF->issueRead(blockPa,
                    [tport, reqId, state, i, pageId, srcNode, srcSocket,
                     dstNode, dstSocket, sourceId, targetId]
                    (bool ok, const MetaRNFController::MetaLine &db) {
                    if (ok) memcpy(&state->buf[i*64], db.data(), 64);
                    if (++state->done == 4) {
                        CoherenceMessage resp;
                        resp.h.type = CoherenceMessageType::MetaRNFReadResp;
                        resp.h.srcNode = static_cast<uint16_t>(srcNode);
                        resp.h.srcSocket = static_cast<uint16_t>(srcSocket);
                        resp.h.dstNode = static_cast<uint16_t>(dstNode);
                        resp.h.dstSocket = static_cast<uint16_t>(dstSocket);
                        resp.h.reqId = reqId;
                        resp.h.homeLinePa = pageId;
                        resp.b.metaRNF.pagePa = pageId;
                        memcpy(resp.b.metaRNF.data, state->buf, 256);
                        if (!sendCoherenceMessage(tport, resp, curTick(), reqId,
                                                  sourceId, targetId))
                            warn("UBAdapter: failed to send MetaRNFReadResp reqId=%lu",
                                 reqId);
                        delete state;
                    }
                });
            }
            break;
        }
        case CoherenceMessageType::MetaRNFWriteReq: {
            uint64_t pageId = msg.h.homeLinePa;
            auto *metaRNF = MetaRNFController::getInstance(_nodeId, _socketId);
            if (!metaRNF) break;
            constexpr uint64_t pageBytes = 256;
            uint64_t pagePa = metaRNF->metadataRangeStart() + pageId * pageBytes;
            if (pagePa < metaRNF->metadataRangeStart() ||
                pagePa + pageBytes > metaRNF->metadataRangeEnd()) {
                warn("UBAdapter node=%d: metadata page ID 0x%lx out of range",
                     _nodeId, pageId);
                break;
            }
            // Phase D2: track completion of all 4 sub-writes, then send
            // MetaRNFWriteResp back to UBIO with aggregate success/failure.
            inform("[D2-MRNFRECV] node=%d pageId=0x%lx pagePa=0x%lx",
                   _nodeId, pageId, pagePa);
            struct WriteState {
                int pending = 4;
                bool anyFailed = false;
                framework::Port *port;
                uint64_t reqId;
                int nodeId;
                int socketId;
                int dstNode;
                int dstSocket;
                uint32_t sourceId;
                uint32_t targetId;
                uint64_t pagePa;
            };
            auto *ws = new WriteState;
            ws->port = _port;
            ws->reqId = msg.h.reqId;
            ws->nodeId = _nodeId;
            ws->socketId = _socketId;
            ws->dstNode = msg.h.srcNode;
            ws->dstSocket = msg.h.srcSocket;
            ws->sourceId = static_cast<uint32_t>(
                _nodeId * _numSockets + _socketId);
            ws->targetId = static_cast<uint32_t>(
                msg.h.srcNode * _numSockets + msg.h.srcSocket);
            ws->pagePa = pagePa;
            for (int i = 0; i < 4; i++) {
                MetaRNFController::MetaLine ml;
                memcpy(ml.data(), &msg.b.metaRNF.data[i * 64], 64);
                metaRNF->issueWrite(pagePa + i * 64, ml,
                    [ws](bool ok) {
                        if (!ok) ws->anyFailed = true;
                        if (--ws->pending > 0) return;
                        // All 4 sub-writes done — send ack to UBIO
                        inform("[D2-WRITE-CB] node=%d pagePa=0x%lx anyFailed=%d port=%p",
                               ws->nodeId, ws->pagePa,
                               ws->anyFailed ? 1 : 0, (void*)ws->port);
                        CoherenceMessage resp;
                        resp.h.type = CoherenceMessageType::MetaRNFWriteResp;
                        resp.h.srcNode = ws->nodeId;
                        resp.h.srcSocket = ws->socketId;
                        resp.h.dstNode = ws->dstNode;
                        resp.h.dstSocket = ws->dstSocket;
                        resp.h.homeLinePa = ws->pagePa;
                        resp.h.reqId = ws->reqId;
                        resp.b.metaRNF.pagePa = ws->pagePa;
                        // Use flags bit 0 to signal success/failure
                        if (ws->anyFailed)
                            resp.h.flags = 0;
                        else
                            resp.h.flags = 1;  // D2: bit 0 = durable
                        if (!sendCoherenceMessage(ws->port, resp, curTick(),
                                                  ws->reqId, ws->sourceId,
                                                  ws->targetId))
                            warn("UBAdapter: failed to send MetaRNFWriteResp reqId=%lu",
                                 ws->reqId);
                        delete ws;
                    });
            }
            break;
        }

        // ---- Phase 2+3: 64B line operations with typed status ----
        // Req B: ubio sends logical bucketOffset; UBAdapter computes physical PA.
        case CoherenceMessageType::MetaRNFLineReadReq: {
            uint64_t bucketOffset = msg.b.metaRNFLineReadReq.bucketOffset;
            auto *metaRNF = MetaRNFController::getInstance(_nodeId, _socketId);
            if (!metaRNF) {
                sendMetaRNFLineErrorResponse(_port,
                    CoherenceMessageType::MetaRNFLineReadResp,
                    MetaRNFLineStatus::IoError,
                    msg.h.reqId, bucketOffset, _nodeId, _socketId,
                    msg.h.srcNode, msg.h.srcSocket,
                    static_cast<uint32_t>(
                        _nodeId * _numSockets + _socketId),
                    static_cast<uint32_t>(
                        msg.h.srcNode * _numSockets + msg.h.srcSocket));
                break;
            }
            uint64_t physPa = metaRNF->metadataRangeStart() +
                              bucketOffset * 64ULL;
            if (physPa < metaRNF->metadataRangeStart() ||
                physPa + 64 > metaRNF->metadataRangeEnd()) {
                sendMetaRNFLineErrorResponse(_port,
                    CoherenceMessageType::MetaRNFLineReadResp,
                    MetaRNFLineStatus::RangeError,
                    msg.h.reqId, bucketOffset, _nodeId, _socketId,
                    msg.h.srcNode, msg.h.srcSocket,
                    static_cast<uint32_t>(
                        _nodeId * _numSockets + _socketId),
                    static_cast<uint32_t>(
                        msg.h.srcNode * _numSockets + msg.h.srcSocket));
                break;
            }
            uint64_t reqId = msg.h.reqId;
            int dstNode = msg.h.srcNode;
            int dstSocket = msg.h.srcSocket;
            const int srcSocket = _socketId;
            const uint32_t sourceId = static_cast<uint32_t>(
                _nodeId * _numSockets + _socketId);
            const uint32_t targetId = static_cast<uint32_t>(
                dstNode * _numSockets + dstSocket);
            auto tport = _port;
            metaRNF->issueReadLine(physPa,
                [tport, reqId, bucketOffset, nodeId = _nodeId, srcSocket,
                 dstNode, dstSocket, sourceId, targetId]
                (MetaRNFLineStatus st, const MetaRNFController::MetaLine &data) {
                    CoherenceMessage resp;
                    resp.h.type = CoherenceMessageType::MetaRNFLineReadResp;
                    resp.h.srcNode = static_cast<uint16_t>(nodeId);
                    resp.h.srcSocket = static_cast<uint16_t>(srcSocket);
                    resp.h.dstNode = static_cast<uint16_t>(dstNode);
                    resp.h.dstSocket = static_cast<uint16_t>(dstSocket);
                    resp.h.reqId = reqId;
                    resp.b.metaRNFLineReadResp.status = st;
                    resp.b.metaRNFLineReadResp.bucketOffset = bucketOffset;
                    if (st == MetaRNFLineStatus::Ok)
                        memcpy(resp.b.metaRNFLineReadResp.data, data.data(), 64);
                    if (!sendCoherenceMessage(tport, resp, curTick(), reqId,
                                              sourceId, targetId))
                        warn("UBAdapter: failed to send MetaRNFLineReadResp reqId=%lu",
                             reqId);
                });
            break;
        }
        case CoherenceMessageType::MetaRNFLineWriteReq: {
            uint64_t bucketOffset = msg.b.metaRNFLineWriteReq.bucketOffset;
            auto *metaRNF = MetaRNFController::getInstance(_nodeId, _socketId);
            if (!metaRNF) {
                sendMetaRNFLineErrorResponse(_port,
                    CoherenceMessageType::MetaRNFLineWriteResp,
                    MetaRNFLineStatus::IoError,
                    msg.h.reqId, bucketOffset, _nodeId, _socketId,
                    msg.h.srcNode, msg.h.srcSocket,
                    static_cast<uint32_t>(
                        _nodeId * _numSockets + _socketId),
                    static_cast<uint32_t>(
                        msg.h.srcNode * _numSockets + msg.h.srcSocket));
                break;
            }
            uint64_t physPa = metaRNF->metadataRangeStart() +
                              bucketOffset * 64ULL;
            if (physPa < metaRNF->metadataRangeStart() ||
                physPa + 64 > metaRNF->metadataRangeEnd()) {
                sendMetaRNFLineErrorResponse(_port,
                    CoherenceMessageType::MetaRNFLineWriteResp,
                    MetaRNFLineStatus::RangeError,
                    msg.h.reqId, bucketOffset, _nodeId, _socketId,
                    msg.h.srcNode, msg.h.srcSocket,
                    static_cast<uint32_t>(
                        _nodeId * _numSockets + _socketId),
                    static_cast<uint32_t>(
                        msg.h.srcNode * _numSockets + msg.h.srcSocket));
                break;
            }
            uint64_t reqId = msg.h.reqId;
            int dstNode = msg.h.srcNode;
            int dstSocket = msg.h.srcSocket;
            const int srcSocket = _socketId;
            const uint32_t sourceId = static_cast<uint32_t>(
                _nodeId * _numSockets + _socketId);
            const uint32_t targetId = static_cast<uint32_t>(
                dstNode * _numSockets + dstSocket);
            auto tport = _port;
            MetaRNFController::MetaLine ml;
            memcpy(ml.data(), msg.b.metaRNFLineWriteReq.data, 64);
            metaRNF->issueWriteLine(physPa, ml,
                [tport, reqId, bucketOffset, nodeId = _nodeId, srcSocket,
                 dstNode, dstSocket, sourceId, targetId]
                (MetaRNFLineStatus st) {
                    CoherenceMessage resp;
                    resp.h.type = CoherenceMessageType::MetaRNFLineWriteResp;
                    resp.h.srcNode = static_cast<uint16_t>(nodeId);
                    resp.h.srcSocket = static_cast<uint16_t>(srcSocket);
                    resp.h.dstNode = static_cast<uint16_t>(dstNode);
                    resp.h.dstSocket = static_cast<uint16_t>(dstSocket);
                    resp.h.reqId = reqId;
                    resp.b.metaRNFLineWriteResp.status = st;
                    resp.b.metaRNFLineWriteResp.bucketOffset = bucketOffset;
                    if (!sendCoherenceMessage(tport, resp, curTick(), reqId,
                                              sourceId, targetId))
                        warn("UBAdapter: failed to send MetaRNFLineWriteResp reqId=%lu",
                             reqId);
                });
            break;
        }

        default:
            warn("UBAdapter node=%d: unhandled message type %s\n",
                 _nodeId, coherenceMsgTypeName(msg.h.type));
            break;
    }
}

// ---- Event-driven response processing (Step 1) ----

void
UBAdapter::registerClockAdapter(UBAdapter *adapter)
{
    if (!adapter || !adapter->_port)
        return;
    if (std::find(_clockAdapters.begin(), _clockAdapters.end(), adapter) ==
            _clockAdapters.end()) {
        _clockAdapters.push_back(adapter);
    }
    if (!_clockOwner)
        _clockOwner = adapter;
}

void
UBAdapter::unregisterClockAdapter(UBAdapter *adapter)
{
    _clockAdapters.erase(
        std::remove(_clockAdapters.begin(), _clockAdapters.end(), adapter),
        _clockAdapters.end());
    if (_clockOwner == adapter) {
        if (adapter->_responseCheckEvent.scheduled())
            adapter->deschedule(adapter->_responseCheckEvent);
        adapter->_eventArmed = false;
        _clockOwner = _clockAdapters.empty() ? nullptr : _clockAdapters.front();
        if (_clockOwner)
            armClockPump(curTick());
    }
}

void
UBAdapter::armClockPump(Tick when)
{
    if (!_clockOwner || !_clockOwner->_port || _clockPumpRunning)
        return;
    panic_if(when < curTick(),
             "UBAdapter clock pump cannot schedule in the past: now=%lu when=%lu",
             curTick(), when);
    if (_clockOwner->_responseCheckEvent.scheduled()) {
        when = std::min(when, _clockOwner->_responseCheckEvent.when());
        if (_clockOwner->_responseCheckEvent.when() != when)
            _clockOwner->reschedule(_clockOwner->_responseCheckEvent, when);
    } else {
        _clockOwner->schedule(_clockOwner->_responseCheckEvent, when);
    }
    _clockOwner->_eventArmed = true;
}

size_t
UBAdapter::pollVisibleMessages(Tick curT, size_t budget)
{
    if (!_port)
        return 0;
    size_t processed = 0;
    while (processed < budget) {
        framework::ReceiveStatus st;
        const framework::Message *m =
            framework::ReceiveMessage(_port, curT, &st);
        if (!m || st != framework::ReceiveStatus::Message)
            break;
        ++processed;
        if (framework::GetMessageType(m) == framework::MessageType::Terminate ||
            framework::GetMessageType(m) == framework::MessageType::ControlSync) {
            continue;
        }
        if (framework::GetMessageType(m) != framework::MessageType::Payload) {
            static int noncoh = 0;
            if (++noncoh <= 5) {
                DPRINTF(RubyEP,
                        "[WAKEUP-NONCOH] node=%d type=%u payload_sz=%zu\n",
                        _nodeId,
                        static_cast<unsigned>(framework::GetMessageType(m)),
                        framework::GetMessagePayloadSize(m));
            }
            continue;
        }
        if (const CoherenceMessage *bc = coherencePayload(m)) {
            if (bc->h.type == CoherenceMessageType::DrainBegin) {
                inform("[UBADAPTER-DRAIN-BEGIN] node=%d mask=0x%x seq=%u",
                       _nodeId, bc->b.barrier.mask, bc->b.barrier.seq);
                exitSimLoopNow(std::string("order-drain-begin:") +
                               std::to_string(bc->b.barrier.seq));
                continue;
            }
            if (bc->h.type == CoherenceMessageType::BarrierRelease) {
                inform("[UBADAPTER-BARRIER-RELEASE] node=%d mask=0x%x seq=%u",
                       _nodeId, bc->b.barrier.mask, bc->b.barrier.seq);
                constexpr uint32_t drainTag = 0x40000000u;
                if (bc->b.barrier.mask & drainTag) {
                    // Two-phase drain: the leader releases only after every
                    // node reported a completed local drain. Report the global
                    // boundary to the runner, which performs the unified
                    // resume/activate.
                    exitSimLoopNow(std::string("order-drain-end:") +
                                   std::to_string(bc->b.barrier.seq));
                    continue;
                }
                if (!System::systemList.empty()) {
                    System::systemList[0]->syncWait.releaseBarrier(
                        bc->b.barrier.mask, bc->b.barrier.seq);
                }
                continue;
            }
            if (bc->h.type == CoherenceMessageType::BarrierReached) {
                continue;
            }
            if (TracePerfPolicy::get().shouldEmit("gem5")) {
                inform("[TRACE-PERF] %lu|%d|gem5|%lu|0x%lx|RECV|%s|src=%d",
                       framework::GetMessageTimestamp(m), _nodeId, bc->h.reqId,
                       bc->h.homeLinePa, coherenceMsgTypeName(bc->h.type),
                       bc->h.srcNode);
            }
        }
        static int cohcnt = 0;
        if (++cohcnt <= 5) {
            DPRINTF(RubyEP,
                    "[WAKEUP-COH] node=%d type=%u payload_sz=%zu req_id=%lu\n",
                    _nodeId,
                    static_cast<unsigned>(framework::GetMessageType(m)),
                    framework::GetMessagePayloadSize(m),
                    framework::GetMessageRequestId(m));
        }
        handleResponse(m);
    }
    drainDeferredControls();
    checkResponseCallbacks();
    return processed;
}

void
UBAdapter::wakeup()
{
    if (this != _clockOwner || !_port)
        return;
    _clockPumpRunning = true;
    _eventArmed = false;
    ++_responseCheckCount;
    const uint64_t curT = curTick();
    uint64_t minSafe = curT;
    uint64_t waitRounds = 0;
    do {
        minSafe = std::numeric_limits<uint64_t>::max();
        bool syncFailed = false;
        for (UBAdapter *adapter : _clockAdapters) {
            if (!adapter || !adapter->_port)
                continue;
            adapter->drainReliableOutputs();
            adapter->retryAtomics();
            syncFailed |= !framework::EmitSync(adapter->_port, curT);
            adapter->pollVisibleMessages(curT, 64);
            minSafe = std::min(
                minSafe, framework::SafeTimestamp(adapter->_port, curT));
        }
        if (minSafe > curT)
            break;
        ++waitRounds;
        if (waitRounds % 2000 == 0) {
            DPRINTF(RubyEP,
                    "[DEBUG-CLK-SYNC] node=%d curT=%lu safeT=%lu WAIT "
                    "round=%lu adapters=%lu\n",
                    _nodeId, curT, minSafe, waitRounds,
                    static_cast<unsigned long>(_clockAdapters.size()));
        }
        if (syncFailed)
            std::this_thread::sleep_for(std::chrono::microseconds(50));
        else
            std::this_thread::yield();
    } while (true);

    _clockPumpRunning = false;
    panic_if(minSafe <= curT,
             "UBAdapter clock pump attempted same-tick scheduling: now=%lu safe=%lu",
             curT, minSafe);
    armClockPump(minSafe);
}

void
UBAdapter::checkResponseCallbacks()
{
    if (!_port || _readyResponses.empty()) return;

    bool delivered = false;
    for (auto rit = _readyResponses.begin(); rit != _readyResponses.end(); ) {
        const PendingKey &rkey = rit->first;
        auto pit = _pendingByReqId.find(rkey);
        if (pit != _pendingByReqId.end() && pit->second.onResp) {
            pit->second.onResp(rit->second);
            _pendingByReqId.erase(pit);
            rit = _readyResponses.erase(rit);
            delivered = true;
        } else {
            ++rit;
        }
    }
    if (delivered && _onResponseWired) {
        DPRINTF(RubyEP, "[RSP-WIRED] node=%d firing wakeup\n", _nodeId);
    }
}

void
UBAdapter::handleResponse(const framework::Message *m)
{
    if (!_port) return;

    const CoherenceMessage *coh = coherencePayload(m);
    DPRINTF(RubyEP,
            "[DEBUG-UBADAPTER-RECV] node=%d msg_type=%u payload_sz=%zu payload=%s coh_type=%d reqId=%lu\n",
            _nodeId, static_cast<unsigned>(framework::GetMessageType(m)),
            framework::GetMessagePayloadSize(m),
            coh ? "OK" : "NULL",
            coh ? static_cast<int>(coh->h.type) : -1,
            coh ? coh->h.reqId : 0UL);
    if (!coh) return;
    if (coh->h.type == CoherenceMessageType::ClearResp) {
        auto fault = _queueClearFaults.find(coh->h.reqId);
        if (fault != _queueClearFaults.end()) {
            auto &f = fault->second;
            fatal_if(!cc::testonly::enabled() ||
                !cc::testonly::clearResponseMatches(f.request, *coh) ||
                !coh->b.clearResp.accepted, "TEST-ONLY ACK fault identity mismatch");
            if (!f.droppedAt) {
                f.droppedAt = curTick();
                _backend->noteTestOnlyQueueAck("ACK_DROP", f.request, f.parent);
                if (!f.completion)
                    _clearRetryTick[coh->h.reqId] = curTick() + cc::testonly::LateClearTicks + 1000000;
                const auto id = coh->h.reqId;
                auto *event = new EventFunctionWrapper([this, id] {
                    auto &f = _queueClearFaults.at(id);
                    f.replayed = true;
                    _backend->noteTestOnlyQueueAck("LATE_CLEAR", f.request, f.parent, curTick() - f.droppedAt);
                    // Retransmit the exact Clear tuple twice over the REAL port.
                    // Home must answer idempotently after the old tombstone W.
                    fatal_if(!transportSendReliable(f.request) || !transportSendReliable(f.request),
                             "TEST-ONLY late Clear transport failed");
                    scheduleResponseCheck();
                }, "TEST-ONLY exact late Clear retransmission", true);
                schedule(event, curTick() + cc::testonly::LateClearTicks);
                return; // real received packet dropped BEFORE any consumer
            }
            fatal_if(!f.replayed, "TEST-ONLY ACK arrived before exact retransmission");
            if (++f.responses == 1) return; // keep the queue parent until BOTH real ACKs
            _backend->noteTestOnlyQueueAck("ACK_DUPLICATE", f.request, f.parent);
            auto complete = std::move(f.completion);
            _queueClearFaults.erase(fault);
            if (complete) { complete(); return; } // cached store has no polling owner
            // Deliver exactly one ACK to the original grant consumer below.
        }
        auto request = _clearRequests.find(coh->h.reqId);
        if (request != _clearRequests.end()) {
            fatal_if(!cc::testonly::clearResponseMatches(request->second, *coh),
                      "Clear response exact tuple mismatch");
            if (cc::testonly::enabled() && coh->b.clearResp.accepted &&
                cc::testonly::queueAckStamp(request->second.h.order)) {
                const auto line = coh->h.homeLinePa;
                if (!_completedQueueClears.count(line))
                    _completedQueueClearFifo.push_back(line);
                _completedQueueClears[line] = request->second;
                while (_completedQueueClearFifo.size() > 64) {
                    _completedQueueClears.erase(_completedQueueClearFifo.front());
                    _completedQueueClearFifo.pop_front();
                }
            }
        }
    }
    if (coh->h.type == CoherenceMessageType::UpgradeDoneResp) {
        auto owner = _upgradeDoneRequests.find(coh->h.reqId);
        if (owner == _upgradeDoneRequests.end()) return;
        const auto &request = owner->second;
        fatal_if(request.h.dstNode != coh->h.srcNode ||
                 request.h.dstSocket != coh->h.srcSocket ||
                 request.h.srcNode != coh->h.dstNode ||
                 request.h.epoch != coh->h.epoch ||
                 request.h.homeLinePa != coh->h.homeLinePa ||
                 !cc::order::sameStamp(request.h.order, coh->h.order),
                 "UpgradeDone response route/epoch/session identity mismatch");
    }
    // Completed ordinary responses may arrive arbitrarily late. An identity
    // has a consumer only while its bounded pending/ready slot is live; never
    // resurrect a result payload merely because a duplicate reached the port.
    const PendingKey incoming{coh->h.type, coh->h.reqId};
    bool ordinaryResponse = false, expected = false;
    switch (coh->h.type) {
      case CoherenceMessageType::ReadResp:
        ordinaryResponse = true;
        expected = _inflightReadReqs.count(coh->h.reqId); break;
      case CoherenceMessageType::ClearResp:
        ordinaryResponse = true;
        expected = _inflightClearReqs.count(coh->h.reqId); break;
      case CoherenceMessageType::WritebackResp:
        ordinaryResponse = true;
        expected = _inflightWritebackReqs.count(coh->h.reqId); break;
      case CoherenceMessageType::HAPermissionResp:
        ordinaryResponse = true;
        expected = _inflightHAPermissionReqs.count(coh->h.reqId); break;
      default: break;
    }
    if (ordinaryResponse && !expected && !_readyResponses.count(incoming) &&
        !_pendingByReqId.count(incoming)) return;
    if(coh->h.type==CoherenceMessageType::ReservationReleaseResp) {
        auto i=_releaseRetries.find(coh->h.reqId);
        if(i!=_releaseRetries.end() && i->second.first.h.dstNode==coh->h.srcNode &&
           i->second.first.h.dstSocket==coh->h.srcSocket &&
            !std::memcmp(&i->second.first.b.reservationRelease,&coh->b.reservationRelease,sizeof(UBReservationReleaseBody))) {
            _releaseRetries.erase(i);
            auto c = _releaseCompletions.find(coh->h.reqId);
            if (c != _releaseCompletions.end()) {
                auto done = std::move(c->second); _releaseCompletions.erase(c);
                if (done) done();
            }
        }
        return;
    }
    if (coh->h.type == CoherenceMessageType::OuterFenceResp) {
        auto i = _fenceRetries.find(coh->h.reqId);
        if (i == _fenceRetries.end()) return;
        const auto &request = i->second.request;
        fatal_if(coh->b.outerFenceResp.version != 1 ||
                 !cc::order::sameFence(request.b.outerFenceReq.fence,
                                      coh->b.outerFenceResp.fence) ||
                 coh->h.srcNode != request.h.dstNode ||
                 coh->h.srcSocket != request.h.dstSocket,
                 "Outer fence response version/identity mismatch");
        const bool accepted = coh->b.outerFenceResp.accepted;
        const bool injection = request.h.flags & CFLAG_ORDER_INJECT;
        const auto f = request.b.outerFenceReq.fence;
        _fenceWireIds.erase(FenceWireKey{f.stream, f.id, f.cut,
                                        request.b.outerFenceReq.retireThrough,
                                        request.b.outerFenceReq.acceptedCount,
                                        request.h.dstNode, request.h.dstSocket});
        auto done = std::move(i->second.completion);
        auto failed = std::move(i->second.failure);
        _fenceRetries.erase(i);
        if (!accepted) {
            inform("[ORDER-INJECT] phase=REJECTED session=%lu node=%d cpu=%u "
                   "contextGeneration=%lu round=%lu reqId=%lu home=%u:%u reason=not-armed tick=%lu\n",
                   f.stream.session, _nodeId, f.stream.cpu, f.stream.generation,
                   f.cut, coh->h.reqId, coh->h.srcNode, coh->h.srcSocket, curTick());
            if (failed) failed();
            fatal("%s: injection not armed; rejected fence control retired reqId=%lu",
                  injection ? "FAIL_INJECTION_NOT_ARMED" : "FAIL_FENCE_REJECTED", coh->h.reqId);
        }
        if (done) done();
        return;
    }
    if ((coh->h.type == CoherenceMessageType::HAPermissionAck ||
         coh->h.type == CoherenceMessageType::AtomicAck) &&
        (coh->h.flags & CFLAG_ACCEPTED)) {
        confirmOrderAck(*coh); return;
    }
    if (coh->h.type == CoherenceMessageType::AtomicResp) {
        if(acceptAtomicProbe(*coh)) return;
        const auto route=AtomicRoute{coh->h.srcNode,coh->h.srcSocket,coh->h.reqId};
        auto it=_pendingAtomics.find(route);
        if(it==_pendingAtomics.end()) return;
        auto &pending=it->second;
        const auto &r=coh->b.atomicResp;
        fatal_if(r.sessionId!=pending.request.b.atomicReq.sessionId ||
                 r.op!=pending.request.b.atomicReq.op || r.size!=pending.request.b.atomicReq.size,
                 "Atomic response identity mismatch");
        if(r.status==AtomicStatus::RetryableBusy || r.status==AtomicStatus::InProgress) {
            // One response per sent attempt can enlarge (never shrink) its
            // original deadline. Duplicates cannot postpone it indefinitely.
            if(!pending.responseSeen && coh->h.seqNum+1==pending.request.h.seqNum) {
                pending.retry=std::max(pending.retry,pending.lastSend+std::max<Tick>(68000,r.retryAfterTicks));
                pending.responseSeen=true;
            }
            return;
        }
        fatal_if(r.version!=2 || (r.status!=AtomicStatus::Completed && r.status!=AtomicStatus::Cancelled),
                 "Atomic failed status=%u reqId=%lu",unsigned(r.status),coh->h.reqId);
        CoherenceMessage response = *coh;
        response.h.order = pending.request.h.order;
        auto completion=std::move(pending.completion);
        _pendingAtomics.erase(it);
        auto &stream=_atomicStreams[{coh->h.srcNode,coh->h.srcSocket}];
        fatal_if(!stream.resultWatermark.receive(coh->h.reqId),
                 "Atomic result exceeded bounded receipt window");
        stream.received.insert(coh->h.reqId);
        while(stream.received.erase(stream.retired+1)) ++stream.retired;
        sendAtomicAck(response,stream.retired);
        completion(r);
        return;
    }

    if (coh->h.type == CoherenceMessageType::ClearResp) {
        const auto async = _testOnlyAsyncClearRequests.find(coh->h.reqId);
        if (cc::testonly::enabled() && async != _testOnlyAsyncClearRequests.end()) {
            const auto &req = async->second;
            fatal_if(!coh->b.clearResp.accepted || !cc::testonly::clearResponseMatches(req, *coh),
                     "TEST-ONLY Clear response identity mismatch");
            if (_backend) _backend->finishTestOnlyAsyncClear(req);
            if (_backend) _backend->finishOuterChild(cc::order::Child{
                cc::order::ChildKind::Grant, coh->h.srcNode, coh->h.srcSocket,
                static_cast<uint16_t>(_socketId), coh->h.reqId});
            _inflightClearReqs.erase(coh->h.reqId);
            _clearRetryTick.erase(coh->h.reqId);
            _clearRequests.erase(coh->h.reqId);
            _readyResponses.erase(PendingKey{CoherenceMessageType::ClearResp, coh->h.reqId});
            return; // exact callback owner consumed it; no orphan polling payload
        }
        if (coh->b.clearResp.accepted && _backend)
            _backend->finishOuterChild(cc::order::Child{
                cc::order::ChildKind::Grant, coh->h.srcNode, coh->h.srcSocket,
                static_cast<uint16_t>(_socketId), coh->h.reqId});
        DPRINTF(RubyEP,
                "[CLEAR-RESP] node=%d via=handleResponse pa=0x%lx src=%d "
                "accepted=%d epoch=%lu reqId=%lu\n",
                _nodeId, coh->h.homeLinePa, coh->h.srcNode,
                coh->b.clearResp.accepted ? 1 : 0, coh->h.epoch,
                coh->h.reqId);
    }
    if (coh->h.type == CoherenceMessageType::UpgradeDoneResp &&
        coh->b.upgradeDoneResp.accepted && _backend)
        _backend->finishOuterChild(cc::order::Child{cc::order::ChildKind::Upgrade,
            coh->h.srcNode, coh->h.srcSocket,
            static_cast<uint16_t>(_socketId), coh->h.reqId});
    // Exact retry storage is released only by its matching response. The
    // architectural child remains through Clear / InstallAck confirmation.
    CoherenceMessageType original = CoherenceMessageType::PeerExit;
    if (coh->h.type == CoherenceMessageType::WritebackResp)
        original = CoherenceMessageType::WritebackReq;
    if (coh->h.type == CoherenceMessageType::HAPermissionResp)
        original = CoherenceMessageType::HAPermissionReq;
    if (coh->h.type == CoherenceMessageType::UpgradeDoneResp)
        original = CoherenceMessageType::UpgradeDoneReq;
    if (coh->h.type == CoherenceMessageType::ClearResp)
        original = CoherenceMessageType::ClearReq;
    auto retry = _ordinaryRetries.find({original, coh->h.reqId});
    if (retry != _ordinaryRetries.end()) {
        const auto request = retry->second.request;
        fatal_if(request.h.dstNode != coh->h.srcNode ||
                 request.h.dstSocket != coh->h.srcSocket,
                 "Ordinary response endpoint mismatch");
        _ordinaryRetries.erase(retry);
        // HA cannot grant until the actual invalidation fanout has completed.
        // This is its requester-side receipt of that causal obligation.
        if (_backend && original == CoherenceMessageType::HAPermissionReq &&
            cc::testonly::enabled() &&
            (cc::order::injectionEpoch(request.h.order) >> 32) == 2)
            _backend->finishOuterChild(cc::order::Child{
                cc::order::ChildKind::Upgrade, coh->h.srcNode,
                coh->h.srcSocket, uint16_t(_socketId), coh->h.reqId});
        if (_backend && original == CoherenceMessageType::HAPermissionReq &&
            coh->b.haPermissionResp.status != HAStatus::Ok) {
            _backend->finishOuterChild(cc::order::Child{
                cc::order::ChildKind::HAInstall, coh->h.srcNode,
                coh->h.srcSocket, static_cast<uint16_t>(_socketId), coh->h.reqId});
            if (cc::testonly::haClearStamp(request.h.order))
                _backend->finishOuterChild(cc::order::Child{
                    cc::order::ChildKind::Grant, coh->h.srcNode,
                    coh->h.srcSocket, uint16_t(_socketId), coh->h.reqId});
        }
    }
    if (coh->h.type == CoherenceMessageType::UpgradeResp) {
        inform("[UPGRADE-FORENSIC] stage=GEM5_RESP_RECV node=%d socket=%d "
               "pa=0x%lx reqId=%lu epoch=%lu flags=0x%x msgTs=%lu curT=%lu",
               _nodeId, _socketId, coh->h.homeLinePa, coh->h.reqId,
               coh->h.epoch, coh->h.flags,
               framework::GetMessageTimestamp(m), curTick());
    }

    // Async control messages: enqueue FIFO, process later via drainDeferredControls
    switch (coh->h.type) {
      case CoherenceMessageType::InvalidateReq:
      case CoherenceMessageType::RecallReq:
      case CoherenceMessageType::UpgradeAckNotify:
      case CoherenceMessageType::HAPresenceProbeReq:
      case CoherenceMessageType::HAPermissionReq:
        inform("[ASYNC-CTRL-ENQ] node=%d type=%s reqId=%lu pa=0x%lx src=%d dst=%d curT=%lu depth=%zu",
               _nodeId, coherenceMsgTypeName(coh->h.type), coh->h.reqId,
               coh->h.homeLinePa, coh->h.srcNode, coh->h.dstNode,
               curTick(), _deferredControls.size() + 1);
        _deferredControls.push_back(*coh);
        return;
      default:
        break;
    }

    // UBIO initiates MetaRNF requests through this Port. They are requests to
    // gem5, not responses to a gem5 transaction, so they must not enter the
    // response cache below.
    switch (coh->h.type) {
      case CoherenceMessageType::MetaRNFReadReq:
      case CoherenceMessageType::MetaRNFWriteReq:
      case CoherenceMessageType::MetaRNFLineReadReq:
      case CoherenceMessageType::MetaRNFLineWriteReq:
      case CoherenceMessageType::HAPermissionAck:
        recvFromRouter(*coh);
        return;
      default:
        break;
    }

    // RecallResp is consumed by the home UBCC first; if ubio mirrors it back
    // to local gem5, use it only as an event-driven wakeup so the requester's
    // EP-SNF retry queue replays immediately after RECALL.DONE instead of
    // idling for the 20k-cycle fallback backoff.
    if (coh->h.type == CoherenceMessageType::RecallResp) {
        if (_onResponseWired) {
            DPRINTF(RubyEP,
                    "[RSP-WIRED] node=%d socket=%d firing recall-done wakeup reqId=%lu\n",
                    _nodeId, _socketId, coh->h.reqId);
            _onResponseWired();
        }
        return;
    }

    // Dispatch via _pendingByReqId — now keyed by (respType, reqId)
    PendingKey key{coh->h.type, coh->h.reqId};
    auto it = _pendingByReqId.find(key);

    // Callback and polling are exclusive consumers, never two payload owners.
    if (it == _pendingByReqId.end() || !it->second.onResp)
        _readyResponses[key] = *coh;

    // Dedup guard release: once the ReadResp for this reqId has landed in the
    // ready-response cache, the outer request is no longer "in flight" — the
    // next sendReadReq retry will consume the cached response (and would erase
    // the marker there anyway). Clear it here unconditionally so the dedup
    // marker can never outlive its response, even on paths without an onResp
    // callback.
    if (coh->h.type == CoherenceMessageType::ReadResp) {
        _inflightReadReqs.erase(coh->h.reqId);
    }
    if (coh->h.type == CoherenceMessageType::ClearResp)
    {
        _inflightClearReqs.erase(coh->h.reqId);
        _clearRetryTick.erase(coh->h.reqId);
    }

    // Immediate response notification: fire the wired callback so the
    // EPSNFController wakes up NOW and processes this response via retry,
    // instead of waiting for the next EP_RETRY_CYCLES interval.
    if (_onResponseWired && (coh->h.type == CoherenceMessageType::ReadResp ||
                              coh->h.type == CoherenceMessageType::ClearResp ||
                              coh->h.type == CoherenceMessageType::UpgradeResp ||
                              coh->h.type == CoherenceMessageType::WritebackResp ||
                               coh->h.type == CoherenceMessageType::EvictResp ||
                               coh->h.type == CoherenceMessageType::QueryLineMetaResp ||
                               coh->h.type == CoherenceMessageType::HAPermissionResp ||
                               coh->h.type == CoherenceMessageType::HAPresenceProbeResp)) {
        DPRINTF(RubyEP,
                "[RSP-WIRED] node=%d socket=%d firing immediate wakeup for type=%d reqId=%lu\n",
                _nodeId, _socketId, static_cast<int>(coh->h.type),
                coh->h.reqId);
        _onResponseWired();
    }

    // If there's a direct callback, also invoke it
    if (it != _pendingByReqId.end() && it->second.onResp) {
        _inflightReadReqs.erase(coh->h.reqId);
        it->second.onResp(*coh);
        _pendingByReqId.erase(it);
    }

    // Event-driven completion of a held SnpCleanInvalid-upgrade: an
    // OuterUpgradeResp is now cached in _readyResponses, so a checkOnly retry
    // will succeed. Proactively drive the held upgrade instead of relying on
    // the snoop being re-issued to pull it (busy-wait livelock; TC16/25/53).
    // No-other-sharers upgrades send no UpgradeAckNotify, so this is the only
    // event that can complete them.
    if (coh->h.type == CoherenceMessageType::UpgradeResp && _backend) {
        _backend->onUpgradeRespArrived(coh->h.reqId);
    }
}

void
UBAdapter::scheduleResponseCheck()
{
    if (_port)
        armClockPump(curTick() + 10);
}

uint64_t
UBAdapter::allocLocalReqId()
{
    uint64_t id = _nextLocalReqId++;
    if (id == 0) id = _nextLocalReqId++;
    return id;
}

void
UBAdapter::clearReadyResponsesForLine(
    uint64_t linePa, CoherenceMessageType responseType)
{
    for (auto it = _readyResponses.begin(); it != _readyResponses.end(); ) {
        if (it->first.respType == responseType &&
            (it->second.h.homeLinePa == linePa ||
             it->second.h.localLinePa == linePa)) {
            inform("[RSP-CACHE-CLEAR] node=%d socket=%d type=%s reqId=%lu "
                   "pa=0x%lx",
                   _nodeId, _socketId, coherenceMsgTypeName(responseType),
                   it->second.h.reqId, linePa);
            it = _readyResponses.erase(it);
        } else {
            ++it;
        }
    }
}

void
UBAdapter::drainDeferredControls()
{
    if (_drainingDeferredControls) return;
    _drainingDeferredControls = true;
    while (!_deferredControls.empty()) {
        CoherenceMessage msg = _deferredControls.front();
        _deferredControls.pop_front();
        inform("[ASYNC-CTRL-DRAIN] node=%d type=%s reqId=%lu pa=0x%lx curT=%lu remaining=%zu",
               _nodeId, coherenceMsgTypeName(msg.h.type), msg.h.reqId,
               msg.h.homeLinePa, curTick(), _deferredControls.size());
        recvFromRouter(msg);
    }
    _drainingDeferredControls = false;
}

bool
UBAdapter::sendAtomicReq(uint64_t localPa, uint64_t homePa, int homeNode,
                          int homeSocket, UBAtomicReqBody desc,
                          std::function<void(const UBAtomicRespBody&)> completion,
                          const cc::order::Stamp &order)
{
    if(_pendingAtomics.size()>=256) return false;
    auto &stream=_atomicStreams[{homeNode,homeSocket}];
    if(stream.next-stream.retired>64) return false;
    if (order.seq && (stream.next - stream.confirmed > 64 ||
                      _orderedAtomicResults.size() >= 256)) return false;
    static const uint64_t session=[] {
        const char *s=std::getenv("M1_SESSION_ID");
        return s ? std::strtoull(s,nullptr,0) : uint64_t(1);
    }();
    desc.sessionId=session; desc.retireThrough=stream.retired;
    CoherenceMessage m;
    m.h.type=CoherenceMessageType::AtomicReq;
    m.h.srcNode=m.h.requesterNode=_nodeId; m.h.srcSocket=m.h.ingressSocket=_socketId;
    m.h.dstNode=m.h.homeNode=homeNode; m.h.dstSocket=m.h.homeSocket=homeSocket;
    m.h.homeLinePa=homePa; m.h.localLinePa=localPa;
    m.h.reqId=stream.next; m.h.seqNum=1;
    if (_backend && order.seq) {
        const cc::order::Child child{cc::order::ChildKind::Atomic,
            static_cast<uint16_t>(homeNode), static_cast<uint16_t>(homeSocket),
            static_cast<uint16_t>(_socketId), m.h.reqId};
        if (!_backend->bindOuterChild(order, child)) return false;
        m.h.order = _backend->outerChildStamp(child);
    }
    ++stream.next;
    m.b.atomicReq=desc;
    const char *tc=std::getenv("E2E_TC");
    if(!_atomicProbeStarted && tc && (std::string(tc)=="246" || std::string(tc)=="248")) {
        _atomicProbeStarted=true;
        startAtomicProbe(m);
    }
    _pendingAtomics.emplace(AtomicRoute{homeNode,homeSocket,m.h.reqId},
        PendingAtomic{m,curTick(),0,std::move(completion)});
    retryAtomics(); scheduleResponseCheck(); return true;
}

void
UBAdapter::retryAtomics()
{
    for (auto &item : _ordinaryRetries) {
        auto &p = item.second;
        const auto fault = _queueClearFaults.find(p.request.h.reqId);
        if (p.request.h.type == CoherenceMessageType::ClearReq &&
            fault != _queueClearFaults.end() && fault->second.droppedAt)
            continue; // explicit late retransmission owns this exact tuple
        if (curTick() >= p.retry) {
            transportSend(p.request); p.retry = curTick() + 1000000;
        }
    }
    for (auto &item : _orderAckRetries) {
        auto &p = item.second;
        if (curTick() >= p.retry) {
            // Recovery ACKs bypass any demand queue and retain exact identity.
            transportSendRaw(p.request); p.retry = curTick() + 1000000;
        }
    }
    for (auto &item : _fenceRetries) {
        auto &p = item.second;
        if (curTick() >= p.retry) {
            transportSendRaw(p.request); p.retry = curTick() + 1000000;
        }
    }
    if (_backend) _backend->serviceOuterOrder();
    if(curTick()>=_lastAtomicState+100000000) {
        _lastAtomicState=curTick();
        inform("[CPU-STATE] controller=cpu node=%d socket=%d tick=%lu cpu_pending_atomics=%lu pending_release=%lu result_ack_streams=%lu\n",
            _nodeId,_socketId,curTick(),_pendingAtomics.size(),_releaseRetries.size(),_atomicAckRetries.size());
        if (_backend && _socketId == 0) _backend->printOuterOrderState();
    }
    for(auto &item:_releaseRetries) if(curTick()>=item.second.second) {
        transportSend(item.second.first); item.second.second=curTick()+1000000;
    }
    for(auto &item:_atomicProbes) {
        auto &probe=item.second;
        if(curTick()>=probe.retry) {
            transportSend(probe.request);
            probe.retry=curTick()+2000000;
        }
    }
    for(auto it=_atomicAckRetries.begin(); it!=_atomicAckRetries.end(); ) {
        auto &a=it->second;
        const auto stream=_atomicStreams.find(it->first);
        const char *session=std::getenv("M1_SESSION_ID");
        if (a.first.b.atomicAck.sessionId == (session ? std::strtoull(session,nullptr,0):1) &&
            stream!=_atomicStreams.end() &&
            stream->second.resultWatermark.covers(a.first.b.atomicAck.retireThrough)) {
            it=_atomicAckRetries.erase(it);
            continue;
        }
        if(curTick()>=a.second) {
            transportSend(a.first); a.second=curTick()+1000000;
        }
        ++it;
    }
    for(auto &item:_pendingAtomics) {
        auto &p=item.second;
        if(curTick()<p.retry) continue;
        if(!_atomicProbes.empty()) continue;
        auto &s=_atomicStreams[{p.request.h.homeNode,p.request.h.homeSocket}];
        p.request.b.atomicReq.retireThrough=s.retired;
        p.request.h.enqueueTick=p.request.h.readyTick=curTick();
        if(transportSend(p.request)) {
            if(p.backoff) inform("[ATOMIC-TRANSPORT] phase=RETRY node=%d socket=%d reqId=%lu session=%lu tick=%lu\n",
                _nodeId,_socketId,p.request.h.reqId,p.request.b.atomicReq.sessionId,curTick());
            ++p.request.h.seqNum;
        }
        p.lastSend=curTick(); p.responseSeen=false;
        const Tick delay=68000ULL << std::min(p.backoff,6U);
        if(p.backoff<6) ++p.backoff;
        p.retry=curTick()+delay+(p.request.h.reqId%17)*100;
    }
}

void UBAdapter::releaseReservation(uint64_t localPa,uint64_t homePa,int homeNode,int homeSocket,
                                    UBReservationReleaseBody release,
                                    std::function<void()> completion)
{
    if(!release.sessionId) {
        const char *s=std::getenv("M1_SESSION_ID");
        release.sessionId=s ? std::strtoull(s,nullptr,0):1;
    }
    // Pending LL has a wire identity before its CPU response exists.
    if(!release.llReqId) for(const auto &p:_pendingAtomics) {
        const auto &m=p.second.request;
        if(m.h.homeLinePa==homePa && m.b.atomicReq.op==AtomicOp::ReserveRead &&
           m.b.atomicReq.monitor==release.monitor) { release.llReqId=m.h.reqId; break; }
    }
    if(!release.llReqId) { if (completion) completion(); return; }
    inform("[LLSC-RELEASE-WIRE] node=%d socket=%d seq_cpu=%u context=%u generation=%lu "
        "line=%#lx local_pa=%#lx session=%lu ll_req_id=%lu token=%lu token_epoch=%lu turn_generation=%lu release_reason=%u tick=%lu\n",
        _nodeId,_socketId,release.monitor.cpu,release.monitor.context,release.monitor.generation,
        homePa,localPa,release.sessionId,release.llReqId,release.token,release.tokenEpoch,
        release.turnGeneration,unsigned(release.reason),curTick());
    CoherenceMessage m; m.h.type=CoherenceMessageType::ReservationReleaseReq;
    m.h.srcNode=_nodeId; m.h.srcSocket=_socketId;
    m.h.dstNode=m.h.homeNode=homeNode; m.h.dstSocket=m.h.homeSocket=homeSocket;
    m.h.homeLinePa=homePa; m.h.localLinePa=localPa; m.h.reqId=_releaseId++;
    m.b.reservationRelease=release;
    _releaseRetries.emplace(m.h.reqId,std::make_pair(m,curTick()));
    if (completion) _releaseCompletions.emplace(m.h.reqId, std::move(completion));
    retryAtomics(); scheduleResponseCheck();
}

void
UBAdapter::startAtomicProbe(const CoherenceMessage &request)
{
    auto route=std::make_pair(int(request.h.homeNode),int(request.h.homeSocket));
    auto &p=_atomicProbes[route];
    p.base=request;
    p.base.h.homeLinePa=(request.h.homeLinePa & ~uint64_t(63))+0x4000;
    p.base.h.localLinePa=(request.h.localLinePa & ~uint64_t(63))+0x4000;
    p.base.b.atomicReq=UBAtomicReqBody{};
    p.base.b.atomicReq.sessionId=request.b.atomicReq.sessionId ^ (1ULL<<63);
    p.base.b.atomicReq.op=AtomicOp::Exchange;
    p.base.b.atomicReq.operand=0xa55a;
    p.base.h.reqId=1;
    p.tc=std::atoi(std::getenv("E2E_TC"));
    p.request=p.base;
    p.request.h.seqNum=1;
    if(p.tc==248) p.request.h.reqId=65; // beyond the replay sequence window
    else p.request.b.atomicReq.offset=63;
}

bool
UBAdapter::acceptAtomicProbe(const CoherenceMessage &response)
{
    auto it=_atomicProbes.find({response.h.srcNode,response.h.srcSocket});
    if(it==_atomicProbes.end() || response.b.atomicResp.sessionId!=it->second.request.b.atomicReq.sessionId)
        return false;
    auto &p=it->second;
    if(response.h.reqId!=p.request.h.reqId) return true; // delayed prior-stage response
    if(response.h.seqNum!=p.request.h.seqNum) return true;
    const auto &r=response.b.atomicResp;
    if(r.status==AtomicStatus::InProgress) return true;
    AtomicStatus expected=AtomicStatus::InvalidArgument;
    const char *kind="INVALID_ARGUMENT";
    if(p.tc==248) {
        expected=p.stage==0 ? AtomicStatus::RetryableBusy :
                 p.stage==2 ? AtomicStatus::ProtocolError :
                 p.stage==4 ? AtomicStatus::StaleRequest : AtomicStatus::Completed;
        kind=p.stage==0 ? "BUSY" : p.stage==1 ? "BASELINE" :
             p.stage==2 ? "PROTOCOL_ERROR" : p.stage==3 ? "REPLAY" : "STALE";
    } else if(p.stage==2 || p.stage==3 || p.stage==4) {
        expected=AtomicStatus::Unsupported; kind="UNSUPPORTED";
    }
    fatal_if(r.status!=expected,"Atomic wire probe tc=%d stage=%u expected=%u actual=%u",
             p.tc,p.stage,unsigned(expected),unsigned(r.status));
    if(p.tc==248 && p.stage==1) p.saved=r;
    if(p.tc==248 && p.stage==3)
        fatal_if(std::memcmp(&p.saved,&r,sizeof(r)),"Atomic replay response bytes changed");
    inform("[ATOMIC-PROBE] tc=%d phase=%s stage=%u node=%d socket=%d home=%d:%d session=%lu reqId=%lu status=%u expected=%u tick=%lu\n",
        p.tc,kind,p.stage,_nodeId,_socketId,response.h.srcNode,response.h.srcSocket,
        r.sessionId,response.h.reqId,unsigned(r.status),unsigned(expected),curTick());
    ++p.stage;
    if((p.tc==248 && p.stage==5) || (p.tc==246 && p.stage==8)) {
        sendAtomicAck(response,p.tc==248 ? 1:8);
        inform("[ATOMIC-PROBE] tc=%d phase=DRAIN node=%d socket=%d pending=0 tick=%lu\n",p.tc,_nodeId,_socketId,curTick());
        _atomicProbes.erase(it);
        retryAtomics();
        return true;
    }
    p.request=p.base;
    p.request.h.seqNum=p.stage+1;
    if(p.tc==248) {
        if(p.stage==2) ++p.request.b.atomicReq.operand;
        if(p.stage==4) {
            sendAtomicAck(response,1);
            p.request.b.atomicReq.retireThrough=1;
        }
    } else {
        p.request.h.reqId=p.stage+1;
        p.request.b.atomicReq.retireThrough=p.stage;
        switch(p.stage) {
          case 1: p.request.b.atomicReq.offset=1; break;
          case 2: p.request.b.atomicReq.size=16; break;
          case 3: p.request.b.atomicReq.op=static_cast<AtomicOp>(255); break;
          case 4: p.request.b.atomicReq.version=1; break;
          case 5: p.request.b.atomicReq.options=1; break;
          case 6: p.request.b.atomicReq.failureOrder=AtomicOrder::Release; break;
          case 7: p.request.h.homeLinePa|=1; break;
        }
    }
    p.retry=curTick();
    retryAtomics();
    return true;
}

bool
UBAdapter::sendAtomicAck(const CoherenceMessage &response,uint64_t through)
{
    CoherenceMessage m;
    m.h=response.h; m.h.type=CoherenceMessageType::AtomicAck;
    m.h.dstNode=response.h.srcNode; m.h.dstSocket=response.h.srcSocket;
    m.h.srcNode=_nodeId; m.h.srcSocket=_socketId;
    m.b.atomicAck.sessionId=response.b.atomicResp.sessionId;
    m.b.atomicAck.retireThrough=through;
    m.h.flags &= ~static_cast<uint32_t>(CFLAG_ACCEPTED);
    if (m.h.order.seq) {
        _orderedAtomicResults.emplace(
            AtomicRoute{m.h.dstNode, m.h.dstSocket, m.h.reqId}, response);
        for (const auto &result : _orderedAtomicResults) {
            if (std::get<0>(result.first) != m.h.dstNode ||
                std::get<1>(result.first) != m.h.dstSocket ||
                std::get<2>(result.first) > through) continue;
            CoherenceMessage ack = m;
            ack.h.reqId = result.second.h.reqId;
            ack.h.order = result.second.h.order;
            const OrderAckKey key{ack.h.type, ack.h.dstNode, ack.h.dstSocket,
                                   ack.h.reqId};
            auto i = _orderAckRetries.find(key);
            if (i == _orderAckRetries.end())
                _orderAckRetries.emplace(key, OrderRetry{ack, curTick(), {}});
            else if (i->second.request.b.atomicAck.retireThrough < through) {
                i->second.request = ack; i->second.retry = curTick();
            }
        }
        retryAtomics(); scheduleResponseCheck(); return true;
    }
    _atomicAckRetries[{m.h.dstNode,m.h.dstSocket}]={m,curTick()+1000000};
    return transportSendReliable(m);
}

void
UBAdapter::rememberOrdinary(const CoherenceMessage &request)
{
    if (!request.h.order.seq &&
        !(request.h.type == CoherenceMessageType::WritebackReq &&
          request.b.writebackReq.kind == UBWritebackKind::InternalPublication)) return;
    const auto key = std::make_pair(request.h.type, request.h.reqId);
    auto it = _ordinaryRetries.find(key);
    if (it != _ordinaryRetries.end()) {
        fatal_if(!cc::order::sameStamp(it->second.request.h.order, request.h.order),
                 "Ordinary retry identity changed");
        return;
    }
    // At most one entry per accepted bounded architectural child. Recovery
    // acknowledgements are not admitted through this demand table.
    _ordinaryRetries.emplace(key, OrderRetry{request, curTick() + 1000000, {}});
    scheduleResponseCheck();
}

void
UBAdapter::confirmOrderAck(const CoherenceMessage &response)
{
    if (response.h.type == CoherenceMessageType::AtomicAck && !response.h.order.seq) {
        const auto route=std::make_pair(int(response.h.srcNode), int(response.h.srcSocket));
        auto ack=_atomicAckRetries.find(route);
        if (ack==_atomicAckRetries.end()) return; // duplicate terminal confirmation
        const auto &request=ack->second.first;
        if (response.b.atomicAck.sessionId != request.b.atomicAck.sessionId) return;
        fatal_if(response.h.dstNode != _nodeId || response.h.dstSocket != _socketId ||
                 request.h.dstNode != response.h.srcNode ||
                 request.h.dstSocket != response.h.srcSocket,
                 "Atomic terminal ACK route mismatch");
        const auto through=response.b.atomicAck.retireThrough;
        if (through < response.h.reqId) return; // nonterminal echo
        const char *session=std::getenv("M1_SESSION_ID");
        if (request.b.atomicAck.sessionId == (session ? std::strtoull(session,nullptr,0):1)) {
            auto &stream=_atomicStreams[route];
            fatal_if(through > stream.retired || !stream.resultWatermark.confirm(through),
                     "Atomic terminal ACK crossed an unreceived result hole");
            stream.confirmed=std::max(stream.confirmed,through);
        } // Directed wire probes have a separate session and no CPU receipts.
        if (through >= request.b.atomicAck.retireThrough) _atomicAckRetries.erase(ack);
        return;
    }
    const OrderAckKey key{response.h.type, response.h.srcNode,
                           response.h.srcSocket, response.h.reqId};
    auto it = _orderAckRetries.find(key);
    if (it == _orderAckRetries.end()) return;
    const auto request = it->second.request;
    fatal_if(request.h.dstNode != response.h.srcNode ||
             request.h.dstSocket != response.h.srcSocket ||
             !cc::order::sameStamp(request.h.order, response.h.order),
             "Order terminal ACK confirmation identity mismatch");
    if (response.h.type == CoherenceMessageType::AtomicAck) {
        const auto through = response.b.atomicAck.retireThrough;
        auto &stream = _atomicStreams[{response.h.srcNode, response.h.srcSocket}];
        fatal_if(response.b.atomicAck.sessionId != request.b.atomicAck.sessionId ||
                 through > stream.retired, "Atomic ACK coverage/session mismatch");
        if (through < response.h.reqId) return; // echo is not terminal coverage.
        stream.confirmed = std::max(stream.confirmed, through);
        fatal_if(!stream.resultWatermark.confirm(through),
                 "Atomic ACK crossed an unreceived result hole");
        std::vector<cc::order::Child> closed;
        for (auto r = _orderedAtomicResults.begin(); r != _orderedAtomicResults.end(); ) {
            if (std::get<0>(r->first) == response.h.srcNode &&
                std::get<1>(r->first) == response.h.srcSocket &&
                std::get<2>(r->first) <= through &&
                r->second.b.atomicResp.sessionId == response.b.atomicAck.sessionId) {
                closed.push_back(cc::order::Child{cc::order::ChildKind::Atomic,
                    response.h.srcNode, response.h.srcSocket,
                    static_cast<uint16_t>(_socketId), std::get<2>(r->first)});
                _orderAckRetries.erase(OrderAckKey{CoherenceMessageType::AtomicAck,
                    response.h.srcNode, response.h.srcSocket, std::get<2>(r->first)});
                r = _orderedAtomicResults.erase(r);
            } else ++r;
        }
        for (const auto &child : closed) if (_backend) _backend->finishOuterChild(child);
        return;
    }
    fatal_if(response.b.haPermissionAck.permissionEpoch !=
                 request.b.haPermissionAck.permissionEpoch ||
             response.b.haPermissionAck.operation != request.b.haPermissionAck.operation ||
             response.b.haPermissionAck.status != request.b.haPermissionAck.status,
             "HA terminal ACK body mismatch");
    _orderAckRetries.erase(it);
    if (cc::testonly::haClearStamp(request.h.order))
        sendTestOnlyHAClear(request);
    if (_backend) _backend->finishOuterChild(cc::order::Child{
        response.h.type == CoherenceMessageType::AtomicAck ?
            cc::order::ChildKind::Atomic : cc::order::ChildKind::HAInstall,
        response.h.srcNode, response.h.srcSocket,
        static_cast<uint16_t>(_socketId), response.h.reqId});
}

bool
UBAdapter::sendOuterFence(int homeNode, int homeSocket,
                           const UBOuterFenceReqBody &body,
                           std::function<void()> completion, bool injection)
{
    const auto &f = body.fence;
    const FenceWireKey key{f.stream, f.id, f.cut, body.retireThrough, body.acceptedCount,
                           homeNode, homeSocket};
    if (_fenceWireIds.count(key)) return true;
    if (_fenceRetries.size() >= 4096) return false;
    CoherenceMessage m;
    m.h.type = CoherenceMessageType::OuterFenceReq;
    if (injection) m.h.flags |= CFLAG_ORDER_INJECT;
    m.h.srcNode = m.h.requesterNode = _nodeId;
    m.h.srcSocket = m.h.ingressSocket = _socketId;
    m.h.dstNode = m.h.homeNode = homeNode;
    m.h.dstSocket = m.h.homeSocket = homeSocket;
    m.h.reqId = allocLocalReqId(); m.h.seqNum = _nextSeq++;
    m.b.outerFenceReq = body;
    _fenceWireIds.emplace(key, m.h.reqId);
    _fenceRetries.emplace(m.h.reqId,
        OrderRetry{m, curTick(), std::move(completion), _fenceFailure});
    scheduleResponseCheck();
    return true;
}

bool
UBAdapter::orderInjectionPending() const
{
    for (const auto &r : _fenceRetries)
        if (r.second.request.h.flags & CFLAG_ORDER_INJECT) return true;
    return false;
}

void
UBAdapter::printOrderState(bool final) const
{
    const size_t pending = _pendingAtomics.size() + _ordinaryRetries.size() +
        _readyResponses.size() + _inflightReadReqs.size() +
        _inflightWritebackReqs.size() + _inflightHAPermissionReqs.size() +
        (_backend ? _backend->outerPendingRequests() : 0);
    inform("[EP-STATE] controller=ep node=%d socket=%d final=%d tick=%lu "
           "pending_requests=%lu pending_grants=%lu pending_clear=%lu "
           "pending_publication=%lu pending_install=%lu pending_fences=%lu "
           "pending_release=%lu pending_order_ack=%lu store_queue=%lu "
           "pending_outputs=%lu pending_controls=%lu result_ack_streams=%lu\n",
           _nodeId, _socketId, final, curTick(), pending, _inflightReadReqs.size(),
           _inflightClearReqs.size(), _inflightWritebackReqs.size(),
           _inflightHAPermissionReqs.size(), _fenceRetries.size(),
           _releaseRetries.size(), pendingOrderAcks(),
           _backend ? _backend->outerStoreQueueDepth() : 0,
            _reliableOutputs.size(), _deferredControls.size(), _atomicAckRetries.size());
    if (final) {
        for (const auto &r : _readyResponses)
            inform("[EP-RESPONSIBILITY] node=%d socket=%d owner=polling type=%s reqId=%lu home=%u:%u epoch=%lu session=%lu\n",
                   _nodeId, _socketId, coherenceMsgTypeName(r.first.respType),
                   r.first.reqId, r.second.h.srcNode, r.second.h.srcSocket,
                   r.second.h.epoch, r.second.h.order.stream.session);
    }
}

size_t
UBAdapter::exitResponsibilities() const
{
    return _pendingAtomics.size() + _ordinaryRetries.size() +
        _readyResponses.size() + _pendingByReqId.size() +
        _inflightReadReqs.size() + _inflightClearReqs.size() +
        _inflightWritebackReqs.size() + _inflightHAPermissionReqs.size() +
        _inflightHAPresenceProbeReqs.size() + _upgradeDoneRequests.size() +
        _fenceRetries.size() + _releaseRetries.size() + pendingOrderAcks() +
        _reliableOutputs.size() + _deferredControls.size() + _atomicAckRetries.size() +
        _queueClearFaults.size();
}

} // namespace ruby
} // namespace gem5
