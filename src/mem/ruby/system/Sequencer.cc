/*
 * Copyright (c) 2019-2021,2023 ARM Limited
 * All rights reserved.
 *
 * The license below extends only to copyright in the software and shall
 * not be construed as granting a license to any other intellectual
 * property including but not limited to intellectual property relating
 * to a hardware implementation of the functionality of the software
 * licensed hereunder.  You may use the software subject to the license
 * terms below provided that you ensure that this notice is replicated
 * unmodified and in its entirety in all distributions of the software,
 * modified or unmodified, in source code or in binary form.
 *
 * Copyright (c) 1999-2008 Mark D. Hill and David A. Wood
 * Copyright (c) 2013 Advanced Micro Devices, Inc.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are
 * met: redistributions of source code must retain the above copyright
 * notice, this list of conditions and the following disclaimer;
 * redistributions in binary form must reproduce the above copyright
 * notice, this list of conditions and the following disclaimer in the
 * documentation and/or other materials provided with the distribution;
 * neither the name of the copyright holders nor the names of its
 * contributors may be used to endorse or promote products derived from
 * this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
 * "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
 * LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
 * A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
 * OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 * SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
 * LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 * THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

#include "mem/ruby/system/Sequencer.hh"
#include "mem/ruby/system/SERequestContract.hh"

#include <cstdlib>
#include <algorithm>
#include <set>

#include "base/logging.hh"
#include "sim/core.hh"
#include "sim/sim_exit.hh"
#include "sim/system.hh"
#include "cpu/thread_context.hh"
#include "cpu/testers/rubytest/RubyTester.hh"
#include "debug/LLSC.hh"
#include "debug/ProtocolTrace.hh"
#include "debug/RubyHitMiss.hh"
#include "debug/RubySequencer.hh"
#include "debug/RubyStats.hh"
#include "mem/packet.hh"
#include "mem/packet_access.hh"
#include "mem/ruby/profiler/Profiler.hh"
#include "mem/ruby/protocol/PrefetchBit.hh"
#include "mem/ruby/protocol/RubyAccessMode.hh"
#include "mem/ruby/slicc_interface/RubyRequest.hh"
#include "mem/ruby/slicc_interface/RubySlicc_Util.hh"
#include "mem/ruby/system/RubySystem.hh"
#include "config/ruby_protocol_chi.hh"

#if RUBY_PROTOCOL_CHI
#include "mem/ruby/protocol/chi/ep/EPBackend.hh"
#include "protocol/OuterOrder.hh"
#endif

namespace gem5
{

namespace ruby
{
std::set<Sequencer *> Sequencer::outerSequencers;
std::map<int, Sequencer::Phase1Control> Sequencer::phase1Controls;

Sequencer::Sequencer(const Params &p)
    : RubyPort(p), m_outerRetryEvent([this]{ trySendRetries(); }, "LLSC failed-pair backoff"),
      m_orderWakeEvent([this]{ orderWakeup(); }, "Outer order completion"),
      m_IncompleteTimes(MachineType_NUM),
      deadlockCheckEvent([this]{ wakeup(); }, "Sequencer deadlock check")
{
    m_outstanding_count = 0;

    m_ruby_system = p.ruby_system;

    m_dataCache_ptr = p.dcache;
    const char *sePrimitives = std::getenv("EP_SE_PRIMITIVES");
    m_sePrimitives = sePrimitives && std::string(sePrimitives) == "1";
    const char *tokenMode=std::getenv("M1_LLSC_MODE");
    m_outerOrder = Request::outerOrderEnabled();
    m_outerTokenMode=(m_sePrimitives || m_outerOrder) && tokenMode &&
        std::string(tokenMode)=="token";
    const char *session = std::getenv("M1_SESSION_ID");
    m_orderSession = session ? std::strtoull(session, nullptr, 0) : 0;
    if (m_outerOrder) {
        const char *domain = std::getenv("EP_ORDER_DOMAIN");
        fatal_if(domain && std::string(domain) != "split-ISH" &&
                 std::string(domain) != "wide-ISH", "Invalid EP_ORDER_DOMAIN");
        m_orderWideISH = domain && std::string(domain) == "wide-ISH";
    }
    outerSequencers.insert(this);
    // Outer-order capacity experiments need the requester to admit the real
    // configured queue depth plus a rejected successor; keep the bound finite.
    m_max_outstanding_requests = p.max_outstanding_requests;
    if (m_outerOrder) {
        const char *capacity = std::getenv("EP_STORE_QUEUE_CAPACITY");
        const auto depth = capacity ? std::strtoul(capacity, nullptr, 0) : 64;
        fatal_if(depth == 0 || depth > 4096, "Invalid EP_STORE_QUEUE_CAPACITY");
        m_max_outstanding_requests = std::max(m_max_outstanding_requests,
                                             int(depth + 2));
    }
    m_deadlock_threshold = p.deadlock_threshold;

    m_coreId = p.coreid; // for tracking the two CorePair sequencers
    assert(m_max_outstanding_requests > 0);
    assert(m_deadlock_threshold > 0);

    m_unaddressedTransactionCnt = 0;

    m_runningGarnetStandalone = p.garnet_standalone;

#if RUBY_PROTOCOL_CHI
    m_haEpBackend = dynamic_cast<EPBackend *>(p.ha_ep_backend);
    fatal_if(p.ha_ep_backend && !m_haEpBackend,
             "%s: ha_ep_backend is not an EPBackend", name());
    if (m_haEpBackend && m_haEpBackend->haEndpointEnabled()) {
        m_haEpBackend->registerHADataCache(
            p.ha_source_socket, m_dataCache_ptr);
        inform("[HA-SEQ-ATTACH] seq=%s socket=%d backend=%s\n",
               name(), p.ha_source_socket, m_haEpBackend->name());
    }
    if(m_haEpBackend) m_haEpBackend->registerAtomicSequencer(this);
#endif
    m_haSourceSocket = p.ha_source_socket;
    if (m_sePrimitives && m_dataCache_ptr) {
        auto env = [](const char *key) { const char *v = std::getenv(key); return v ? v : "unset"; };
        inform("[LLSC-MODE] entry=%s llsc_mode=%s se_primitives=%s rounds=%s tc=%s "
               "num_nodes=%s num_sockets=%s seq_cpu=%d context=-1 source_socket=%d "
                "context_source=first_request seq=%s\n", env("M1_ENTRY"), env("M1_LLSC_MODE"),
               env("EP_SE_PRIMITIVES"), env("EP_SE_TEST_ROUNDS"), env("M1_TC"),
               env("M1_NUM_NODES"), env("M1_NUM_SOCKETS"), m_version, m_haSourceSocket, name());
        registerExitCallback([this] { llscSummary(); });
    }
    if ((m_outerOrder || m_sePrimitives) && m_dataCache_ptr)
        registerExitCallback([this] { printOrderCpuState(true); });

    m_num_pending_invs = 0;
    m_cache_inv_pkt = nullptr;

    // These statistical variables are not for display.
    // The profiler will collate these across different
    // sequencers and display those collated statistics.
    m_outstandReqHist.init(10);
    m_latencyHist.init(10);
    m_hitLatencyHist.init(10);
    m_missLatencyHist.init(10);

    for (int i = 0; i < RubyRequestType_NUM; i++) {
        m_typeLatencyHist.push_back(new statistics::Histogram());
        m_typeLatencyHist[i]->init(10);

        m_hitTypeLatencyHist.push_back(new statistics::Histogram());
        m_hitTypeLatencyHist[i]->init(10);

        m_missTypeLatencyHist.push_back(new statistics::Histogram());
        m_missTypeLatencyHist[i]->init(10);
    }

    for (int i = 0; i < MachineType_NUM; i++) {
        m_hitMachLatencyHist.push_back(new statistics::Histogram());
        m_hitMachLatencyHist[i]->init(10);

        m_missMachLatencyHist.push_back(new statistics::Histogram());
        m_missMachLatencyHist[i]->init(10);

        m_IssueToInitialDelayHist.push_back(new statistics::Histogram());
        m_IssueToInitialDelayHist[i]->init(10);

        m_InitialToForwardDelayHist.push_back(new statistics::Histogram());
        m_InitialToForwardDelayHist[i]->init(10);

        m_ForwardToFirstResponseDelayHist.push_back(
            new statistics::Histogram());
        m_ForwardToFirstResponseDelayHist[i]->init(10);

        m_FirstResponseToCompletionDelayHist.push_back(
            new statistics::Histogram());
        m_FirstResponseToCompletionDelayHist[i]->init(10);
    }

    for (int i = 0; i < RubyRequestType_NUM; i++) {
        m_hitTypeMachLatencyHist.push_back(
            std::vector<statistics::Histogram *>());
        m_missTypeMachLatencyHist.push_back(
            std::vector<statistics::Histogram *>());

        for (int j = 0; j < MachineType_NUM; j++) {
            m_hitTypeMachLatencyHist[i].push_back(new statistics::Histogram());
            m_hitTypeMachLatencyHist[i][j]->init(10);

            m_missTypeMachLatencyHist[i].push_back(
                new statistics::Histogram());
            m_missTypeMachLatencyHist[i][j]->init(10);
        }
    }

}

Sequencer::~Sequencer()
{
    if (m_orderWakeEvent.scheduled()) deschedule(m_orderWakeEvent);
    outerSequencers.erase(this);
}

void
Sequencer::scheduleOrderWakeup()
{
    if (!m_orderWakeEvent.scheduled())
        schedule(m_orderWakeEvent, clockEdge(Cycles(1)));
}

bool
Sequencer::orderDrained() const
{
#if RUBY_PROTOCOL_CHI
    if (m_outerOrder && m_haEpBackend) {
        for (const auto &entry : m_orderStreams) {
            cc::order::Stream stream{m_orderSession, uint32_t(m_orderPhysicalCpu),
                                    entry.first.first, entry.first.second};
            if (!m_haEpBackend->outerOrderDrained(stream)) return false;
        }
    }
#endif
    return true;
}

int
Sequencer::outstandingCount() const
{
    return m_outstanding_count + m_UnaddressedRequestTable.size() +
           m_orderFences.size() + m_outerReleasesPending + !orderDrained() +
           bool(m_phase1LlHeld);
}

void
Sequencer::orderWakeup()
{
    if (m_phase1LlRelease && m_phase1LlHeld) {
        m_phase1LlRelease = false;
        auto completion = std::move(m_phase1LlHeld);
        m_phase1LlHeld = {};
        completion();
        m_phase1HeldTokenKnown = false;
    }
    // Never park the coherence controller or its snoop/completion ports.
    for (auto it = m_orderFences.begin(); it != m_orderFences.end();) {
        if (!it->second.outerDone || !it->second.tlbiDone) {
            ++it;
            continue;
        }
        PacketPtr pkt = it->first;
        const auto state = it->second;
        it = m_orderFences.erase(it);
        inform("[ORDER-CPU-FENCE] phase=RETURN cpu=%d context=%u generation=%lu "
               "id=%lu cut=%lu kind=%s option=%u tick=%lu\n", m_version,
               state.context, state.generation, state.id, state.cut,
               pkt->req->isOuterDsb() ? "dsb" : "dmb",
               pkt->req->getOuterFenceOption(), curTick());
        ruby_unaddressed_callback(pkt);
    }
#if RUBY_PROTOCOL_CHI
    if (m_outerOrder && m_haEpBackend) {
        if (ruby::EPBackend::testOnlyOrderDeliveryArmed(m_outerContext, m_orderPhysicalCpu))
            m_haEpBackend->serviceOuterOrder();
        for (auto it = m_orderStreams.begin(); it != m_orderStreams.end();) {
            cc::order::Stream stream{m_orderSession, uint32_t(m_orderPhysicalCpu),
                                    it->first.first, it->first.second};
        if (it->first != std::make_pair(uint32_t(m_outerContext),
                                            m_outerGeneration) &&
                m_haEpBackend->outerOrderDrained(stream)) {
                m_orderFenceIds.erase(it->first);
                it = m_orderStreams.erase(it);
            } else {
                ++it;
            }
        }
    }
#endif
    trySendRetries();
    testDrainComplete();
    if (!m_orderFences.empty() || !orderDrained() || m_outerReleasesPending)
        scheduleOrderWakeup();
}

bool
Sequencer::prepareOuterAccess(PacketPtr pkt)
{
#if RUBY_PROTOCOL_CHI
    if (!m_outerOrder || !m_haEpBackend || pkt->req->isInstFetch() ||
        pkt->req->isMemMgmt() || pkt->req->isPrefetch() ||
        pkt->req->isPTWalk() || (!pkt->isRead() && !pkt->isWrite()))
        return true;
    auto &req = *pkt->req;
    // A resumed context cannot escape its old generation's outstanding ACKs.
    // Other contexts and all snoop/recovery paths remain independent.
    const uint32_t context = req.hasContextId() ? req.contextId() : m_version;
    if (!req.getOuterOrderSeq()) {
        for (const auto &entry : m_orderStreams) {
            if (entry.first.first == context &&
                entry.first.second != m_outerGeneration &&
                !m_haEpBackend->outerOrderDrained(cc::order::Stream{
                    m_orderSession, uint32_t(m_orderPhysicalCpu), context, entry.first.second})) {
                scheduleOrderWakeup();
                return false;
            }
        }
    }
    cc::order::Access access;
    fatal_if(m_orderPhysicalCpu < 0, "Outer order CPU mapping was not configured");
    access.stream = {m_orderSession, uint32_t(m_orderPhysicalCpu),
                    uint32_t(req.hasContextId() ? req.contextId() : m_version),
                    m_outerGeneration};
    access.seq = req.getOuterOrderSeq();
    if (access.seq) {
        access.stream.cpu = req.getOuterOrderCpu();
        access.stream.context = req.getOuterOrderContext();
        access.stream.generation = req.getOuterOrderGeneration();
    }
    access.address = pkt->getAddr();
    access.load = pkt->isRead() || pkt->isAtomicOp();
    access.store = pkt->isWrite() || pkt->isAtomicOp();
    access.acquire = req.isAcquire();
    access.release = req.isRelease();
    const auto &atomic = req.getAtomicDescriptor();
    if (atomic.valid) {
        access.acquire |= atomic.order == 1 || atomic.order == 3 || atomic.order == 4;
        access.release |= atomic.order == 2 || atomic.order == 3 || atomic.order == 4;
    }
    access.domain = m_orderWideISH || !m_haEpBackend->isDsmAddrCrossNode(pkt->getAddr()) ?
        cc::order::Domain::Inner : cc::order::Domain::Outer;
    if (req.getOuterShareability() == 1) access.domain = cc::order::Domain::Inner;
    if (!m_haEpBackend->outerOrderCanAccept(access)) {
        scheduleOrderWakeup();
        return false;
    }
    if (!access.seq) {
        if (m_orderStreams.size() >= 64 &&
            !m_orderStreams.count({access.stream.context, access.stream.generation})) {
            scheduleOrderWakeup();
            return false;
        }
        access.seq = m_haEpBackend->registerOuterAccess(access);
        if (!access.seq) {
            scheduleOrderWakeup();
            return false;
        }
        req.setOuterOrder(access.seq, access.stream.cpu, access.stream.context,
                          access.stream.generation);
        m_orderStreams[{access.stream.context, access.stream.generation}] = access.seq;
        if (pkt->isWrite() && !pkt->isAtomicOp() && pkt->getSize() == sizeof(uint64_t)) {
            const auto value = pkt->getLE<uint64_t>();
            m_haEpBackend->traceArchitectureStore("ARCH", access.stream, access.seq,
                                                 access.address, value);
            m_haEpBackend->traceArchitectureStore("ENQUEUE", access.stream, access.seq,
                                                 access.address, value);
        }
    }
#endif
    return true;
}

void
Sequencer::completeOuterAccess(PacketPtr pkt)
{
#if RUBY_PROTOCOL_CHI
    if (m_outerOrder && m_haEpBackend && pkt->req->getOuterOrderSeq()) {
        const auto &req = *pkt->req;
        cc::order::Stream stream{m_orderSession, req.getOuterOrderCpu(),
                                req.getOuterOrderContext(),
                                req.getOuterOrderGeneration()};
        if (req.outerOrderSquashed())
            m_haEpBackend->cancelOuterAccess(stream, req.getOuterOrderSeq(),
                                             !pkt->isAtomicOp());
        else
            m_haEpBackend->completeOuterAccess(stream, req.getOuterOrderSeq(),
                                              pkt->getAddr());
        scheduleOrderWakeup();
    }
#endif
}

RequestStatus
Sequencer::makeOuterFence(PacketPtr pkt)
{
#if RUBY_PROTOCOL_CHI
    fatal_if(!m_outerOrder || !m_haEpBackend,
             "Architecture outer fence requires EP_OUTER_ORDER and EPBackend");
    auto &req = *pkt->req;
    if (m_orderFences.size() >= size_t(m_max_outstanding_requests)) {
        scheduleOrderWakeup();
        return RequestStatus_BufferFull;
    }
    const uint32_t context = req.hasContextId() ? req.contextId() : m_version;
    for (const auto &entry : m_orderStreams) {
        if (entry.first.first == context && entry.first.second != m_outerGeneration &&
            !m_haEpBackend->outerOrderDrained(cc::order::Stream{
                m_orderSession, uint32_t(m_orderPhysicalCpu), context, entry.first.second})) {
            scheduleOrderWakeup();
            return RequestStatus_BufferFull;
        }
    }
    if (!req.getOuterFenceId()) {
        if (m_outerContext != -1 && uint32_t(m_outerContext) != context)
            advanceContextGeneration("fence_context_fallback");
        m_outerContext = context;
        auto stream = m_orderStreams.find({context, m_outerGeneration});
        req.setOuterOrder(stream == m_orderStreams.end() ? 0 : stream->second,
                          m_orderPhysicalCpu, context, m_outerGeneration);
        req.setOuterFenceId(++m_orderFenceIds[{context, m_outerGeneration}]);
    }
    cc::order::Fence fence;
    fence.stream = {m_orderSession, req.getOuterOrderCpu(),
                    req.getOuterOrderContext(), req.getOuterOrderGeneration()};
    fence.id = req.getOuterFenceId();
    fence.cut = req.getOuterOrderSeq();
    fence.kind = req.isOuterDsb() ? cc::order::FenceKind::Dsb :
                                  cc::order::FenceKind::Dmb;
    const auto option = req.getOuterFenceOption();
    // ARM CRm[3:2]: OSH=00, NSH=01, ISH=10, full-system=11.
    switch (option >> 2) {
      case 0: fence.domain = cc::order::Domain::Outer; break;
      case 1: case 2: fence.domain = cc::order::Domain::Inner; break;
      default: fence.domain = cc::order::Domain::System; break;
    }
    // LD orders preceding reads before following reads AND writes. ST only
    // selects stores. Reserved encodings conservatively use full access.
    fence.access = (option & 3) == 1 ? cc::order::AccessClass::Loads :
                   (option & 3) == 2 ? cc::order::AccessClass::Stores :
                                       cc::order::AccessClass::All;
    m_orderFences.emplace(pkt, OrderFenceState{fence.id, fence.cut,
        fence.stream.generation, fence.stream.context, false, !req.isTlbiSync()});
    if (!m_haEpBackend->submitOuterFence(fence, [this, pkt] {
            auto it = m_orderFences.find(pkt);
            if (it != m_orderFences.end()) it->second.outerDone = true;
            scheduleOrderWakeup();
        })) {
        m_orderFences.erase(pkt);
        scheduleOrderWakeup();
        return RequestStatus_BufferFull;
    }
    inform("[ORDER-CPU-FENCE] phase=INVOKE cpu=%d context=%u generation=%lu "
           "id=%lu cut=%lu kind=%s option=%u tick=%lu\n", m_version,
           fence.stream.context, fence.stream.generation, fence.id, fence.cut,
           req.isOuterDsb() ? "dsb" : "dmb", option, curTick());
    if (req.isTlbiSync()) {
        insertRequest(pkt, RubyRequestType_TLBI_SYNC, RubyRequestType_TLBI_SYNC);
        issueRequest(pkt, RubyRequestType_TLBI_SYNC);
    }
    // Even an empty stream has a fence retirement identity to preserve until
    // this generation is retired.
    m_orderStreams.try_emplace({context, req.getOuterOrderGeneration()}, fence.cut);
    scheduleOrderWakeup();
    return RequestStatus_Issued;
#else
    panic("Outer fences require the CHI EP protocol");
#endif
}

bool
Sequencer::bypassBackingStore(Addr address) const
{
#if RUBY_PROTOCOL_CHI
    return m_haEpBackend &&
           m_haEpBackend->isDsmAddrCrossNode(makeLineAddress(address));
#else
    return false;
#endif
}

bool
Sequencer::needsHAPermission(Addr address) const
{
#if RUBY_PROTOCOL_CHI
    if (!m_haEpBackend || !m_haEpBackend->haEndpointEnabled())
        return false;

    uint64_t homePa = 0;
    uint64_t epoch = 0;
    int homeNode = -1;
    int homeSocket = 0;
    return m_haEpBackend->resolveHAStoreTarget(
        makeLineAddress(address), m_haSourceSocket, homePa, homeNode,
        homeSocket, epoch);
#else
    return false;
#endif
}

bool
Sequencer::haDirectStoreMissEnabled() const
{
    const char *value = std::getenv("HA_ABLATE_STORE_MISS_READ_FIRST");
    return value && value[0] != '\0' && value[0] != '0';
}

int
Sequencer::requestHAReadPermission(Addr address, DataBlock& data,
                                   bool storeMiss)
{
#if RUBY_PROTOCOL_CHI
    if (!needsHAPermission(address))
        return 0;

    const Addr lineAddr = makeLineAddress(address);
    auto requests = m_RequestTable.find(lineAddr);
    fatal_if(requests == m_RequestTable.end() || requests->second.empty(),
             "%s: HA load gate without a sequencer request for line %#x",
             name(), lineAddr);
    const RubyRequestType expected = storeMiss ? RubyRequestType_ST
                                               : RubyRequestType_LD;
    const bool linkedRead = (m_sePrimitives || m_outerOrder) && !storeMiss &&
        requests->second.front().m_type == RubyRequestType_Load_Linked;
    const auto &request = requests->second.front();
    const bool validType = request.m_type == expected || linkedRead ||
        seSCReadGate(storeMiss, m_sePrimitives || m_outerOrder,
            request.m_type == RubyRequestType_Store_Conditional,
            request.m_second_type == RubyRequestType_ST, request.pkt->isLLSC(),
            request.pkt->isWrite(), request.pkt->isAtomicOp());
    if (!validType) {
        const auto &r = requests->second.front();
        const auto pkt = r.pkt;
        inform("[HA-GATE-MISMATCH] seq=%s line=%#lx store_miss=%d expected=%s "
               "actual_primary=%s actual_secondary=%s packet_cmd=%s is_llsc=%d "
               "is_atomic=%d queue_depth=%u pc=%#lx context=%d\n", name(), lineAddr,
               storeMiss, RubyRequestType_to_string(expected), RubyRequestType_to_string(r.m_type),
               RubyRequestType_to_string(r.m_second_type), pkt->cmdString(), pkt->isLLSC(),
               pkt->isAtomicOp(), requests->second.size(), pkt->req->hasPC() ? pkt->req->getPC() : 0,
               pkt->req->hasContextId() ? int(pkt->req->contextId()) : -1);
    }
    fatal_if(!validType,
             "%s: wrong request type entered HA read gate for line %#x",
             name(), lineAddr);

    auto [it, inserted] = m_haPermissions.try_emplace(lineAddr);
    HAPermissionState &state = it->second;
    if (inserted) {
        state.isWrite = false;
        if (!m_haEpBackend->resolveHAStoreTarget(
                lineAddr, m_haSourceSocket, state.homePa, state.homeNode,
                state.homeSocket, state.epoch)) {
            m_haPermissions.erase(it);
            return 0;
        }
        inform("[HA-SLICC-GATE] seq=%s phase=READ_ENTER pa=%#x homePa=%#lx "
               "homeNode=%d homeSocket=%d storeMiss=%d\n",
               name(), lineAddr, state.homePa, state.homeNode,
               state.homeSocket, storeMiss);
    }
    fatal_if(state.isWrite,
             "%s: HA read/write overlap for line %#x", name(), lineAddr);

    if (state.granted) {
        data = state.writeData;
        return m_haEpBackend->prepareHAWritePublication(lineAddr, m_dataCache_ptr)
            ? 2 : 1;
    }

    UBHAPermissionRespBody response;
    const int status = m_haEpBackend->requestHAPermission(
        state.homePa, HAOperation::Read, state.epoch, 0, nullptr, state.homeNode,
        state.homeSocket, state.reqId, response, m_haSourceSocket, false,
        [&] {
            const auto &req = *requests->second.front().pkt->req;
            cc::order::Stamp stamp;
            stamp.stream = {m_orderSession, req.getOuterOrderCpu(),
                req.getOuterOrderContext(), req.getOuterOrderGeneration()};
            stamp.seq = req.getOuterOrderSeq();
            return stamp;
        }());
    if (status == -2)
        return 1;
    fatal_if(status != 1,
             "%s: HA read permission transport failed for line %#x", name(),
             lineAddr);
    fatal_if(response.operation != HAOperation::Read,
             "%s: HA read permission operation mismatch for line %#x", name(),
             lineAddr);
    fatal_if(response.permissionEpoch != state.epoch,
             "%s: HA read permission epoch mismatch for line %#x: got %lu expected %lu",
             name(), lineAddr, response.permissionEpoch, state.epoch);
    if (response.status == HAStatus::RetryableBusy) {
        state.reqId = 0;
        return 1;
    }
    fatal_if(response.status != HAStatus::Ok,
             "%s: HA read permission denied for line %#x status=%s", name(),
             lineAddr, haStatusName(response.status));
    fatal_if(!response.hasData,
             "%s: successful HA read response lacks 64-byte data for line %#x",
             name(), lineAddr);
    data.setData(response.data, 0, 64);
    state.writeData = data;
    state.granted = true;
    inform("[HA-SLICC-GATE] seq=%s phase=READ_GRANTED pa=%#x reqId=%lu "
           "epoch=%lu\n", name(), lineAddr, state.reqId, state.epoch);
    return 2;
#else
    return 0;
#endif
}

bool
Sequencer::isStoreConditional(Addr address) const
{
    const Addr line = makeLineAddress(address);
    auto it = m_RequestTable.find(line);
    fatal_if(it == m_RequestTable.end() || it->second.empty(),
             "%s: store classification without request for line %#x", name(), line);
    const auto &request = it->second.front();
    if (request.m_type != RubyRequestType_Store_Conditional)
        return false;
    fatal_if(!seSCReadGate(true, true, true,
                 request.m_second_type == RubyRequestType_ST,
                 request.pkt->isLLSC(), request.pkt->isWrite(),
                 request.pkt->isAtomicOp()),
             "%s: malformed conditional store for line %#x", name(), line);
    return true;
}

bool
Sequencer::haStoreConditionalCommitReady(Addr address)
{
    // An SC store may only enter the typed HA write path when its architectural
    // monitor still matches. The legacy SC-miss/upgrade paths intentionally
    // leave failed conditionals on the ordinary CleanUnique route so a failed
    // SC never publishes data; only a conditional that will really commit is
    // allowed to acquire the HA write grant and its node-wide local
    // publication barrier.
    if (!(m_sePrimitives || m_outerOrder))
        return false;
    const Addr lineAddr = makeLineAddress(address);
    auto it = m_RequestTable.find(lineAddr);
    if (it == m_RequestTable.end() || it->second.empty())
        return false;
    if (it->second.front().m_type != RubyRequestType_Store_Conditional)
        return false;
    return llscCheckMonitor(lineAddr);
}

void
Sequencer::completeHAStoreConditionalMiss(Addr address, DataBlock& data)
{
    // Read permission publishes the clean base, not conditional write
    // permission. A miss cannot reconstruct the reservation lost on eviction
    // or invalidation. Use the ordinary SC monitor check and payload guard,
    // but complete only this request; aliases must acquire their own permission.
    fatal_if(!needsHAPermission(address) || !isStoreConditional(address) ||
                 llscCheckMonitor(address),
             "%s: invalid HA conditional-store miss completion %#x", name(), address);
    inform("[HA-SLICC-GATE] seq=%s phase=SC_MISS_COMPLETE pa=%#x\n",
           name(), address);
    writeCallback(address, data, true, MachineType_NUM, Cycles(0),
                  Cycles(0), Cycles(0), true);
}

int
Sequencer::requestHAStorePermission(Addr address, DataBlock& data, bool dataValid)
{
#if RUBY_PROTOCOL_CHI
    if (!needsHAPermission(address))
        return 0;

    const Addr lineAddr = makeLineAddress(address);
    auto requests = m_RequestTable.find(lineAddr);
    fatal_if(requests == m_RequestTable.end() || requests->second.empty(),
             "%s: HA store gate without a sequencer request for line %#x",
             name(), lineAddr);
    // A store-conditional is only a real write once its monitor matched. Treat
    // that case exactly like an ordinary store so the HA writer publication
    // barrier retires same-socket/sibling L1 copies that Home (which excludes
    // the whole requesting node) will not invalidate on the wire.
    if (requests->second.front().m_type != RubyRequestType_ST &&
        !haStoreConditionalCommitReady(lineAddr))
        return 0;

    auto [it, inserted] = m_haPermissions.try_emplace(lineAddr);
    HAPermissionState &state = it->second;
    if (inserted) {
        state.isWrite = true;
        if (!m_haEpBackend->resolveHAStoreTarget(
                lineAddr, m_haSourceSocket, state.homePa, state.homeNode,
                state.homeSocket, state.epoch)) {
            m_haPermissions.erase(it);
            return 0;
        }
        inform("[HA-SLICC-GATE] seq=%s phase=WRITE_ENTER pa=%#x homePa=%#lx "
               "homeNode=%d homeSocket=%d\n", name(), lineAddr,
               state.homePa, state.homeNode, state.homeSocket);
        PacketPtr pkt = requests->second.front().pkt;
        const unsigned offset = pkt->getAddr() - lineAddr;
        fatal_if(offset + pkt->getSize() > 64,
                 "%s: HA store crosses line boundary for line %#x", name(),
                 lineAddr);
        state.byteMask = 0;
        for (unsigned i = 0; i < pkt->getSize(); ++i)
            state.byteMask |= 1ULL << (offset + i);
        // The store TBE owns the valid base even while its cache entry is Busy.
        // Do not replace that base with a zero-filled partial CPU packet. The
        // wire mask still describes only the architectural store, not validity
        // of the uncovered bytes (which Home may use only for a self singleton).
        state.writeData = DataBlock(64);
        state.fullLineValid = state.byteMask == ~uint64_t{0};
        if (dataValid) {
            state.writeData = data;
            state.fullLineValid = true;
        } else if (m_haEpBackend->readHADataCacheLine(
                       m_haSourceSocket, lineAddr, state.writeData)) {
            state.fullLineValid = true;
        }
        // Home returns the post-store line. Preserve the actual valid input
        // bytes before applying the packet, rather than measuring that final
        // line as the previous value at writeCallback.
        if (state.fullLineValid && pkt->getSize() == sizeof(uint64_t)) {
            state.storePreimageValid = true;
            std::memcpy(&state.storePrevious, state.writeData.getData(offset, 8), 8);
            std::memcpy(&state.storeGuard, state.writeData.getData(8, 8), 8);
        }
        state.writeData.setData(pkt);
    }
    fatal_if(!state.isWrite,
             "%s: HA read/write overlap for line %#x", name(), lineAddr);

    if (state.granted) {
        data = state.writeData;
        // The grant and the local publication barrier are separate steps.
        // A previous poll may have observed a Busy sibling cache entry; keep
        // retrying the barrier instead of exposing the store before every
        // local holder has really yielded.
        return m_haEpBackend->prepareHAWritePublication(lineAddr, m_dataCache_ptr)
            ? 2 : 1;
    }

    UBHAPermissionRespBody response;
    const int status = m_haEpBackend->requestHAPermission(
        state.homePa, HAOperation::Write, state.epoch, state.byteMask,
        state.writeData.getData(0, 64), state.homeNode, state.homeSocket, state.reqId,
        response, m_haSourceSocket, state.fullLineValid,
        [&] {
            const auto &req = *requests->second.front().pkt->req;
            cc::order::Stamp stamp;
            stamp.stream = {m_orderSession, req.getOuterOrderCpu(),
                req.getOuterOrderContext(), req.getOuterOrderGeneration()};
            stamp.seq = req.getOuterOrderSeq();
            return stamp;
        }());
    if (status == -2)
        return 1;
    fatal_if(status != 1,
             "%s: HA permission transport failed for line %#x", name(),
             lineAddr);
    fatal_if(response.operation != HAOperation::Write,
             "%s: HA permission operation mismatch for line %#x", name(),
             lineAddr);
    fatal_if(response.permissionEpoch != state.epoch,
             "%s: HA permission epoch mismatch for line %#x: got %lu expected %lu",
             name(), lineAddr, response.permissionEpoch, state.epoch);

    if (response.status == HAStatus::RetryableBusy) {
        // sendHAPermissionReq consumed the response and retired the old wire
        // request.  A zero ID causes the next poll to allocate a fresh request.
        state.reqId = 0;
        return 1;
    }
    fatal_if(response.status != HAStatus::Ok,
             "%s: HA write permission denied for line %#x status=%s", name(),
             lineAddr, haStatusName(response.status));
    // UseLocal (reserved[0]==1): the requester owns the singleton latest line,
    // so Home sends no data and the local value must be preserved. Otherwise
    // the response carries the authoritative final line.
    const bool useLocal = response.reserved[0] == 1;
    fatal_if(useLocal && !state.fullLineValid,
             "%s: HA UseLocal grant without a valid uploaded line %#x",
             name(), lineAddr);
    fatal_if(!useLocal && !response.hasData,
             "%s: successful HA write response lacks final 64-byte data "
             "for line %#x", name(), lineAddr);
    if (useLocal) {
        data = state.writeData;
    } else {
        data.setData(response.data, 0, 64);
        state.writeData = data;
    }
    state.granted = true;
    state.useLocal = useLocal;
    inform("[HA-SLICC-GATE] seq=%s phase=WRITE_GRANTED pa=%#x reqId=%lu "
           "epoch=%lu useLocal=%d\n", name(), lineAddr, state.reqId,
            state.epoch, useLocal ? 1 : 0);
    return m_haEpBackend->prepareHAWritePublication(lineAddr, m_dataCache_ptr)
        ? 2 : 1;
#else
    return 0;
#endif
}

bool
Sequencer::haStoreGrantUseLocal(Addr address) const
{
    const Addr lineAddr = makeLineAddress(address);
    auto it = m_haPermissions.find(lineAddr);
    return it != m_haPermissions.end() && it->second.granted &&
           it->second.isWrite && it->second.useLocal;
}

void
Sequencer::completeHAStore(Addr address, DataBlock& data, bool externalHit)
{
    inform("[HA-SLICC-GATE] seq=%s phase=STORE_MUTATE pa=%#x externalHit=%d\n",
           name(), makeLineAddress(address), externalHit);
    // noCoales=true is the ownership boundary: exactly the first ordinary
    // store completes under this permission; any aliases are reissued.
    writeCallback(address, data, externalHit, MachineType_NUM, Cycles(0),
                  Cycles(0), Cycles(0), true);
}

void
Sequencer::notifyEndpointPublication(Addr address)
{
#if RUBY_PROTOCOL_CHI
    // Finalize invokes this action for every transaction. Avoid RubyPort's
    // controller-dependent address helper until we know this line actually
    // owns an HA permission context.
    const Addr lineAddr = address & ~Addr(63);
    auto it = m_haPermissions.find(lineAddr);
    if (it == m_haPermissions.end()) {
        // Legacy UBCC lossless-oneway reuses the same SLICC Final action as
        // HA. This action runs after cache/data and directory publication and
        // immediately before TBE retirement, making it the minimum real local
        // publication hook. The backend ignores unrelated/non-pending lines.
        if (m_haEpBackend &&
            m_haEpBackend->losslessOneWayClearEnabled()) {
            m_haEpBackend->notifyLocalLinePublished(
                lineAddr, m_haSourceSocket);
        }
        return;
    }
    HAPermissionState &state = it->second;
    fatal_if(!state.granted || state.reqId == 0,
             "%s: invalid HA permission completion for line %#x", name(),
             lineAddr);
    const bool isWrite = state.isWrite;
    const uint64_t reqId = state.reqId;
    m_haEpBackend->recordHAInstall(
        lineAddr, state.isWrite ? HAOperation::Write : HAOperation::Read,
        state.epoch, state.homeNode, state.reqId, m_haSourceSocket);
    fatal_if(!m_haEpBackend->acknowledgeHAPermission(
                 state.homePa,
                 state.isWrite ? HAOperation::Write : HAOperation::Read,
                 HAStatus::Ok, state.epoch,
                 state.homeNode, state.homeSocket, state.reqId,
                 m_haSourceSocket),
              "%s: failed to queue HA permission ack for line %#x", name(),
              lineAddr);
    inform("[HA-SLICC-GATE] seq=%s phase=%s_ACK pa=%#x reqId=%lu\n",
           name(), isWrite ? "WRITE" : "READ", lineAddr, reqId);
    m_haPermissions.erase(it);
#endif
}

void
Sequencer::notifyOuterAccessPublished(uint64_t seq, uint32_t cpu,
                                     uint32_t context, uint64_t generation)
{
#if RUBY_PROTOCOL_CHI
    if (m_outerOrder && m_haEpBackend && seq) {
        m_haEpBackend->notifyOuterAccessPublished(
            cc::order::Stream{m_orderSession, cpu, context, generation}, seq);
        scheduleOrderWakeup();
    }
#endif
}

void
Sequencer::llscLoadLinked(const Addr claddr, ContextID context)
{
    fatal_if(m_dataCache_ptr == NULL,
        "%s must have a dcache object to support LLSC requests.", name());
    if (m_sePrimitives || m_outerOrder) {
        // An architectural local monitor tracks one reservation, not one per
        // cache line. A new LL replaces the previous reservation.
        llscClearLocalMonitor("new_ll");
        if (drainState() != DrainState::Running)
            return;
    }
    if ((m_sePrimitives || m_outerOrder) && !m_outerTokenMode) {
        m_sePair.begin(claddr, context, ++m_llscEventSeq);
    }
    // Token mode only bypasses CHI for DSM. Local pthread/startup exclusives
    // still use this callback and need the same allocation-independent monitor.
    if (m_sePrimitives || m_outerOrder) {
        m_localReservation.establish(claddr, context, m_outerGeneration,
                                     ++m_llscEventSeq);
    }
    AbstractCacheEntry *line = m_dataCache_ptr->lookup(claddr);
    if (line) {
        line->setLocked(m_version);
        DPRINTF(LLSC, "LLSC Monitor - inserting load linked - "
                      "addr=0x%lx - cpu=%u\n", claddr, m_version);
    }
    if (llscDebugTarget(claddr)) llscCause(claddr, "ll_return", -1, 0, line ? "legacy_cache" : "no_cache_entry");
}

void
Sequencer::llscClearMonitor(const Addr claddr)
{
    // clear monitor is called for all stores and evictions
    m_localReservation.invalidate(makeLineAddress(claddr));
    if (m_dataCache_ptr == NULL)
        return;
    AbstractCacheEntry *line = m_dataCache_ptr->lookup(claddr);
    if (line && line->isLocked(m_version)) {
        line->clearLocked();
        DPRINTF(LLSC, "LLSC Monitor - clearing due to store - "
                      "addr=0x%lx - cpu=%u\n", claddr, m_version);
    }
}

bool
Sequencer::llscStoreConditional(const Addr claddr, ContextID context_id)
{
    fatal_if(m_dataCache_ptr == NULL,
        "%s must have a dcache object to support LLSC requests.", name());
    AbstractCacheEntry *line = m_dataCache_ptr->lookup(claddr);
    if (m_sePrimitives || m_outerOrder) {
        const bool success = m_localReservation.matches(claddr, context_id,
                                                        m_outerGeneration);
        llscCause(claddr, "sc_return", success, 0, "legacy_monitor");
        consumeSEEvidence(claddr, context_id, success);
        // Even a failed SC consumes the local reservation.
        llscClearLocalMonitor();
        DPRINTF(LLSC, "[SE-SC] addr=%#x cpu=%u success=%d\n",
                claddr, m_version, success);
        return success;
    }
    if (!line)
        return false;

    DPRINTF(LLSC, "LLSC Monitor - clearing due to "
                  "store conditional - "
                  "addr=0x%lx - cpu=%u\n",
                  claddr, m_version);

    if (line->isLocked(m_version)) {
        line->clearLocked();
        return true;
    } else {
        line->clearLocked();
        return false;
    }
}

bool
Sequencer::llscCheckMonitor(const Addr address)
{
    assert(m_dataCache_ptr != NULL);
    const Addr claddr = makeLineAddress(address);
    if (m_sePrimitives || m_outerOrder)
        return m_localReservation.matches(claddr, m_outerContext, m_outerGeneration);
    AbstractCacheEntry *line = m_dataCache_ptr->lookup(claddr);
    if (!line)
        return false;

    if (line->isLocked(m_version)) {
        return true;
    } else {
        return false;
    }
}

void
Sequencer::llscSyncCacheMonitor(Addr address)
{
    if (!m_dataCache_ptr || !(m_sePrimitives || m_outerOrder))
        return;
    const Addr line=makeLineAddress(address);
    auto *entry=m_dataCache_ptr->lookup(line);
    if (entry && m_localReservation.matches(line, m_outerContext, m_outerGeneration))
        entry->setLocked(m_version);
}

void
Sequencer::llscClearLocalMonitor(const char *origin)
{
    releaseOuterMonitor(0, origin);
    m_localReservation.clear();
    m_sePair.clear();
    if (m_dataCache_ptr)
        m_dataCache_ptr->clearLockedAll(m_version);
}

void
Sequencer::seInvalidateReservation(Addr address)
{
    if (m_sePrimitives || m_outerOrder) {
        llscCause(address, "cache_invalidate", -1, -1, "seInvalidateReservation_before");
        // A cache snoop is not a Home token revoke, nor an owner release of a
        // younger LL which happens to use the old reservation's line.
        invalidateSEEvidence(makeLineAddress(address), "external_invalidate");
        DPRINTF(LLSC, "[SE-INVALIDATE] addr=%#x cpu=%u\n", address, m_version);
        llscClearMonitor(address);
    }
}

DrainState
Sequencer::drain()
{
    if (m_dataCache_ptr && m_phase1Control.llK &&
        m_phase1Control.active && m_phase1Control.operation == 2 &&
        (m_phase1Control.resumeCpu < 0 ||
         m_orderPhysicalCpu == m_phase1Control.resumeCpu) &&
        !m_phase1Control.oldScReturned && !m_phase1Control.drainStarted) {
        traceMonitor("DRAIN_BEGIN", m_phase1Control.line);
        m_phase1Control.drainStarted = true;
        phase1Controls[m_outerContext] = m_phase1Control;
    }
    if (m_sePrimitives) {
        advanceContextGeneration("drain");
        DPRINTF(LLSC, "[SE-RESERVATION-CLEAR] reason=drain cpu=%u\n", m_version);
    } else if (m_outerOrder) {
        advanceContextGeneration("drain");
    }
    if (!orderDrained() || m_outerReleasesPending) scheduleOrderWakeup();
    // A held response is a CPU-side test delay, not an ACK gate. Once the real
    // drain generation has advanced it may return stale data and cannot revive
    // the monitor; no Python callback is required during synchronous draining.
    if (m_phase1LlHeld) {
        m_phase1LlRelease = true;
        scheduleOrderWakeup();
    }
    return RubyPort::drain();
}

void
Sequencer::drainResume()
{
    // Also cover an LL whose response arrived while the port was draining.
    if (m_sePrimitives || m_outerOrder) {
        llscClearLocalMonitor("drain");
        m_outerReservation.valid=false;
    }
    RubyPort::drainResume();
    auto control = phase1Controls.find(m_outerContext);
    if (control != phase1Controls.end()) m_phase1Control = control->second;
    if (m_phase1Control.active && m_phase1Control.drainClosed &&
        !m_phase1Control.resumed &&
        m_orderPhysicalCpu == m_phase1Control.resumeCpu) {
        traceMonitor("RESUME", m_phase1Control.line);
        m_phase1Control.resumed = true;
        phase1Controls[m_outerContext] = m_phase1Control;
    }
}

void
Sequencer::wakeup()
{
    assert(drainState() != DrainState::Draining);

    // Check for deadlock of any of the requests
    Cycles current_time = curCycle();

    // Check across all outstanding requests
    [[maybe_unused]] int total_outstanding = 0;

    for (const auto &table_entry : m_RequestTable) {
        for (const auto &seq_req : table_entry.second) {
            if (current_time - seq_req.issue_time < m_deadlock_threshold)
                continue;

            panic("Possible Deadlock detected. Aborting!\n version: %d "
                  "request.paddr: 0x%x m_readRequestTable: %d current time: "
                  "%u issue_time: %d difference: %d\n", m_version,
                  seq_req.pkt->getAddr(), table_entry.second.size(),
                  current_time * clockPeriod(), seq_req.issue_time
                  * clockPeriod(), (current_time * clockPeriod())
                  - (seq_req.issue_time * clockPeriod()));
        }
        total_outstanding += table_entry.second.size();
    }

    assert(m_outstanding_count == total_outstanding + m_outerPending);

    if (m_outstanding_count > 0) {
        // If there are still outstanding requests, keep checking
        schedule(deadlockCheckEvent, clockEdge(m_deadlock_threshold));
    }
}

int
Sequencer::functionalWrite(Packet *func_pkt)
{
    int num_written = RubyPort::functionalWrite(func_pkt);

    for (const auto &table_entry : m_RequestTable) {
        for (const auto& seq_req : table_entry.second) {
            if (seq_req.functionalWrite(func_pkt))
                ++num_written;
        }
    }
    // Functional writes to addresses being monitored
    // will fail (remove) the monitor entry.
    llscClearMonitor(makeLineAddress(func_pkt->getAddr()));

    return num_written;
}

void Sequencer::resetStats()
{
    m_outstandReqHist.reset();
    m_latencyHist.reset();
    m_hitLatencyHist.reset();
    m_missLatencyHist.reset();
    for (int i = 0; i < RubyRequestType_NUM; i++) {
        m_typeLatencyHist[i]->reset();
        m_hitTypeLatencyHist[i]->reset();
        m_missTypeLatencyHist[i]->reset();
        for (int j = 0; j < MachineType_NUM; j++) {
            m_hitTypeMachLatencyHist[i][j]->reset();
            m_missTypeMachLatencyHist[i][j]->reset();
        }
    }

    for (int i = 0; i < MachineType_NUM; i++) {
        m_missMachLatencyHist[i]->reset();
        m_hitMachLatencyHist[i]->reset();

        m_IssueToInitialDelayHist[i]->reset();
        m_InitialToForwardDelayHist[i]->reset();
        m_ForwardToFirstResponseDelayHist[i]->reset();
        m_FirstResponseToCompletionDelayHist[i]->reset();

        m_IncompleteTimes[i] = 0;
    }
}

// Insert the request in the request table. Return RequestStatus_Aliased
// if the entry was already present.
RequestStatus
Sequencer::insertRequest(PacketPtr pkt, RubyRequestType primary_type,
                         RubyRequestType secondary_type)
{
    // See if we should schedule a deadlock check
    if (!deadlockCheckEvent.scheduled() &&
        drainState() != DrainState::Draining) {
        schedule(deadlockCheckEvent, clockEdge(m_deadlock_threshold));
    }

    if (isTlbiCmdRequest(primary_type)) {
        assert(primary_type == secondary_type);

        switch (primary_type) {
        case RubyRequestType_TLBI_EXT_SYNC_COMP:
            // Don't have to store any data on this
            break;
        case RubyRequestType_TLBI:
        case RubyRequestType_TLBI_SYNC:
            {
                incrementUnaddressedTransactionCnt();

                // returns pair<inserted element, was inserted>
                [[maybe_unused]] auto insert_data = \
                    m_UnaddressedRequestTable.emplace(
                        getCurrentUnaddressedTransactionID(),
                        SequencerRequest(
                            pkt, primary_type, secondary_type, curCycle()));

                // if insert_data.second is false, wasn't inserted
                assert(insert_data.second &&
                       "Another TLBI request with the same ID exists");

                DPRINTF(RubySequencer, "Inserting TLBI request %016x\n",
                        getCurrentUnaddressedTransactionID());

                break;
            }

        default:
            panic("Unexpected TLBI RubyRequestType");
        }

        return RequestStatus_Ready;
    }

    // If command is MemSyncReq, it is used to invalidate the cache.
    // As the cache invalidation requests are already issued in invL1(),
    // there is no need to create a new request for the same here.
    // Instead, return RequestStatus_Aliased, and make the sequencer skip
    // an extra issueRequest
    if (pkt->cmd == MemCmd::MemSyncReq) {
        return RequestStatus_Aliased;
    }

    Addr line_addr = makeLineAddress(pkt->getAddr());
    // Check if there is any outstanding request for the same cache line.
    auto &seq_req_list = m_RequestTable[line_addr];

    // For software prefetches, if the same cache line is already requested we
    // can return aliased and skip emplacing it on the request table, this way
    // we won't need to handle any response at all
    if (pkt->cmd.isSWPrefetch() && seq_req_list.size() > 1) {
        return RequestStatus_Aliased;
    }

    // Create a default entry
    seq_req_list.emplace_back(pkt, primary_type,
        secondary_type, curCycle());
    m_outstanding_count++;

    if (seq_req_list.size() > 1) {
        return RequestStatus_Aliased;
    }

    m_outstandReqHist.sample(m_outstanding_count);

    return RequestStatus_Ready;
}

void
Sequencer::markRemoved()
{
    m_outstanding_count--;
}

void
Sequencer::recordMissLatency(SequencerRequest* srequest, bool llscSuccess,
                             const MachineType respondingMach,
                             bool isExternalHit, Cycles initialRequestTime,
                             Cycles forwardRequestTime,
                             Cycles firstResponseTime)
{
    RubyRequestType type = srequest->m_type;
    Cycles issued_time = srequest->issue_time;
    Cycles completion_time = curCycle();

    assert(curCycle() >= issued_time);
    Cycles total_lat = completion_time - issued_time;

    if ((initialRequestTime != 0) && (initialRequestTime < issued_time)) {
        // if the request was combined in the protocol with an earlier request
        // for the same address, it is possible that it will return an
        // initialRequestTime corresponding the earlier request.  Since Cycles
        // is unsigned, we can't let this request get profiled below.

        total_lat = Cycles(0);
    }

    DPRINTFR(ProtocolTrace, "%15s %3s %10s%20s %6s>%-6s %s %d cycles\n",
             curTick(), m_version, "Seq", llscSuccess ? "Done" : "SC_Failed",
             "", "", printAddress(srequest->pkt->getAddr()), total_lat);

    m_latencyHist.sample(total_lat);
    m_typeLatencyHist[type]->sample(total_lat);

    if (isExternalHit) {
        m_missLatencyHist.sample(total_lat);
        m_missTypeLatencyHist[type]->sample(total_lat);

        if (respondingMach != MachineType_NUM) {
            m_missMachLatencyHist[respondingMach]->sample(total_lat);
            m_missTypeMachLatencyHist[type][respondingMach]->sample(total_lat);

            if ((issued_time <= initialRequestTime) &&
                (initialRequestTime <= forwardRequestTime) &&
                (forwardRequestTime <= firstResponseTime) &&
                (firstResponseTime <= completion_time)) {

                m_IssueToInitialDelayHist[respondingMach]->sample(
                    initialRequestTime - issued_time);
                m_InitialToForwardDelayHist[respondingMach]->sample(
                    forwardRequestTime - initialRequestTime);
                m_ForwardToFirstResponseDelayHist[respondingMach]->sample(
                    firstResponseTime - forwardRequestTime);
                m_FirstResponseToCompletionDelayHist[respondingMach]->sample(
                    completion_time - firstResponseTime);
            } else {
                m_IncompleteTimes[respondingMach]++;
            }
        }
    } else {
        m_hitLatencyHist.sample(total_lat);
        m_hitTypeLatencyHist[type]->sample(total_lat);

        if (respondingMach != MachineType_NUM) {
            m_hitMachLatencyHist[respondingMach]->sample(total_lat);
            m_hitTypeMachLatencyHist[type][respondingMach]->sample(total_lat);
        }
    }
}

void
Sequencer::writeCallbackScFail(Addr address, DataBlock& data)
{
    llscClearMonitor(address);
    writeCallback(address, data);
}

void
Sequencer::writeCallback(Addr address, DataBlock& data,
                         const bool externalHit, const MachineType mach,
                         const Cycles initialRequestTime,
                         const Cycles forwardRequestTime,
                         const Cycles firstResponseTime,
                         const bool noCoales)
{
    //
    // Free the whole list as we assume we have had the exclusive access
    // to this cache line when response for the write comes back
    //
    assert(address == makeLineAddress(address));
    assert(m_RequestTable.find(address) != m_RequestTable.end());
    auto &seq_req_list = m_RequestTable[address];

    // Perform hitCallback on every cpu request made to this cache block while
    // ruby request was outstanding. Since only 1 ruby request was made,
    // profile the ruby latency once.
    bool ruby_request = true;
    while (!seq_req_list.empty()) {
        SequencerRequest &seq_req = seq_req_list.front();
        // Atomic Request may be executed remotly in the cache hierarchy
        bool atomic_req =
           ((seq_req.m_type == RubyRequestType_ATOMIC_RETURN) ||
            (seq_req.m_type == RubyRequestType_ATOMIC_NO_RETURN));

        if ((noCoales || atomic_req || m_outerOrder) && !ruby_request) {
            // Do not process follow-up requests
            // (e.g. if full line no present)
            // Reissue to the cache hierarchy
            issueRequest(seq_req.pkt, seq_req.m_second_type);
            break;
        }

        if (ruby_request) {
            assert(seq_req.m_type != RubyRequestType_LD);
            assert(seq_req.m_type != RubyRequestType_Load_Linked);
            assert(seq_req.m_type != RubyRequestType_IFETCH);
            assert(seq_req.m_type != RubyRequestType_ATOMIC_RETURN);
            assert(seq_req.m_type != RubyRequestType_ATOMIC_NO_RETURN);
        }

        // handle write request
        if ((seq_req.m_type != RubyRequestType_LD) &&
            (seq_req.m_type != RubyRequestType_Load_Linked) &&
            (seq_req.m_type != RubyRequestType_IFETCH)) {
            // LL/SC support (tested with ARMv8)
            bool success = true;

            if (seq_req.m_type != RubyRequestType_Store_Conditional) {
                // Regular stores to addresses being monitored
                // will fail (remove) the monitor entry.
                llscClearMonitor(address);
            } else {
                // Store conditionals must first check the monitor
                // if they will succeed or not
                success = llscStoreConditional(
                    address, seq_req.pkt->req->contextId());
                seq_req.pkt->req->setExtraData(success ? 1 : 0);
            }

            // Handle SLICC block_on behavior for Locked_RMW accesses. NOTE: the
            // address variable here is assumed to be a line address, so when
            // blocking buffers, must check line addresses.
            if (seq_req.m_type == RubyRequestType_Locked_RMW_Read) {
                // blockOnQueue blocks all first-level cache controller queues
                // waiting on memory accesses for the specified address that go
                // to the specified queue. In this case, a Locked_RMW_Write must
                // go to the mandatory_q before unblocking the first-level
                // controller. This will block standard loads, stores, ifetches,
                // etc.
                m_controller->blockOnQueue(address, m_mandatory_q_ptr);
            } else if (seq_req.m_type == RubyRequestType_Locked_RMW_Write) {
                m_controller->unblock(address);
            }

            if (ruby_request) {
                recordMissLatency(&seq_req, success, mach, externalHit,
                                  initialRequestTime, forwardRequestTime,
                                  firstResponseTime);
            }

            markRemoved();
            hitCallback(&seq_req, data, success, mach, externalHit,
                        initialRequestTime, forwardRequestTime,
                        firstResponseTime, !ruby_request);
            ruby_request = false;
        } else {
            // handle read request
            assert(!ruby_request);
            markRemoved();
            hitCallback(&seq_req, data, true, mach, externalHit,
                        initialRequestTime, forwardRequestTime,
                        firstResponseTime, !ruby_request);
        }
        seq_req_list.pop_front();
    }

    // free all outstanding requests corresponding to this address
    if (seq_req_list.empty()) {
        m_RequestTable.erase(address);
    }
}

bool
Sequencer::processReadCallback(SequencerRequest &seq_req,
                               DataBlock& data,
                               const bool ruby_request,
                               bool externalHit,
                               const MachineType mach,
                               Cycles initialRequestTime,
                               Cycles forwardRequestTime,
                               Cycles firstResponseTime)
{
    if (m_outerOrder && !ruby_request) {
        // Each architecture identity needs its own TBE Final publication proof.
        // Reissue only same-line aliases; independent relaxed lines stay parallel.
        issueRequest(seq_req.pkt, seq_req.m_second_type);
        return true;
    }
    if (ruby_request) {
        assert((seq_req.m_type == RubyRequestType_LD) ||
               (seq_req.m_type == RubyRequestType_Load_Linked) ||
               (seq_req.m_type == RubyRequestType_IFETCH));
    }
    if ((seq_req.m_type != RubyRequestType_LD) &&
        (seq_req.m_type != RubyRequestType_Load_Linked) &&
        (seq_req.m_type != RubyRequestType_IFETCH) &&
        (seq_req.m_type != RubyRequestType_REPLACEMENT)) {
        // Write request: reissue request to the cache hierarchy
        issueRequest(seq_req.pkt, seq_req.m_second_type);
        return true;
    }
    return false;

}

void
Sequencer::readCallback(Addr address, DataBlock& data,
                        bool externalHit, const MachineType mach,
                        Cycles initialRequestTime,
                        Cycles forwardRequestTime,
                        Cycles firstResponseTime)
{
    //
    // Free up read requests until we hit the first Write request
    // or end of the corresponding list.
    //
    assert(address == makeLineAddress(address));
    assert(m_RequestTable.find(address) != m_RequestTable.end());
    auto &seq_req_list = m_RequestTable[address];

    // Perform hitCallback on every cpu request made to this cache block while
    // ruby request was outstanding. Since only 1 ruby request was made,
    // profile the ruby latency once.
    bool ruby_request = true;
    while (!seq_req_list.empty()) {
        SequencerRequest &seq_req = seq_req_list.front();
        if (processReadCallback(seq_req, data, ruby_request, externalHit, mach,
                                initialRequestTime, forwardRequestTime,
                                firstResponseTime)) {
            break;
        }
        if (ruby_request) {
            recordMissLatency(&seq_req, true, mach, externalHit,
                              initialRequestTime, forwardRequestTime,
                              firstResponseTime);
        }
        markRemoved();
        hitCallback(&seq_req, data, true, mach, externalHit,
                    initialRequestTime, forwardRequestTime,
                    firstResponseTime, !ruby_request);
        ruby_request = false;
        seq_req_list.pop_front();
    }

    // free all outstanding requests corresponding to this address
    if (seq_req_list.empty()) {
        m_RequestTable.erase(address);
    }
}

void
Sequencer::atomicCallback(Addr address, DataBlock& data,
                         const bool externalHit, const MachineType mach,
                         const Cycles initialRequestTime,
                         const Cycles forwardRequestTime,
                         const Cycles firstResponseTime)
{
    //
    // Free the first request (an atomic operation) from the list.
    // Then issue the next request to ruby system as we cannot
    // assume the cache line is present in the cache
    // (the opperation could be performed remotly)
    //
    assert(address == makeLineAddress(address));
    assert(m_RequestTable.find(address) != m_RequestTable.end());
    auto &seq_req_list = m_RequestTable[address];

    // Perform hitCallback only on the first cpu request that
    // issued the ruby request
    bool ruby_request = true;
    while (!seq_req_list.empty()) {
        SequencerRequest &seq_req = seq_req_list.front();

        if (ruby_request) {
            // Check that the request was an atomic memory operation
            // and record the latency
            assert((seq_req.m_type == RubyRequestType_ATOMIC_RETURN) ||
                   (seq_req.m_type == RubyRequestType_ATOMIC_NO_RETURN));
            recordMissLatency(&seq_req, true, mach, externalHit,
                              initialRequestTime, forwardRequestTime,
                              firstResponseTime);
        } else {
            // Read, Write or Atomic request:
            // reissue request to the cache hierarchy
            // (we don't know if op was performed remotly)
            issueRequest(seq_req.pkt, seq_req.m_second_type);
            break;
        }

        // Atomics clean the monitor entry
        llscClearMonitor(address);

        markRemoved();
        ruby_request = false;
        hitCallback(&seq_req, data, true, mach, externalHit,
                    initialRequestTime, forwardRequestTime,
                    firstResponseTime, false);
        seq_req_list.pop_front();
    }

    // free all outstanding requests corresponding to this address
    if (seq_req_list.empty()) {
        m_RequestTable.erase(address);
    }
}

void
Sequencer::hitCallback(SequencerRequest* srequest, DataBlock& data,
                       bool llscSuccess,
                       const MachineType mach, const bool externalHit,
                       const Cycles initialRequestTime,
                       const Cycles forwardRequestTime,
                       const Cycles firstResponseTime,
                       const bool was_coalesced)
{
    if (srequest->m_type == RubyRequestType_Load_Linked &&
        deferPhase1Ll(srequest->pkt,
            [this, request = *srequest, saved = data, llscSuccess, mach,
             externalHit, initialRequestTime, forwardRequestTime,
             firstResponseTime, was_coalesced]() mutable {
                hitCallback(&request, saved, llscSuccess, mach, externalHit,
                    initialRequestTime, forwardRequestTime, firstResponseTime,
                    was_coalesced);
            })) return;
    warn_once("Replacement policy updates recently became the responsibility "
              "of SLICC state machines. Make sure to setMRU() near callbacks "
              "in .sm files!");

    PacketPtr pkt = srequest->pkt;
    Addr request_address(pkt->getAddr());
    RubyRequestType type = srequest->m_type;

    if (was_coalesced) {
        // Notify the controller about a coalesced request so it can properly
        // account for it in its hit/miss stats and/or train prefetchers
        // (this is protocol-dependent)
        m_controller->notifyCoalesced(request_address, type, pkt->req,
                                      data, externalHit);
    }

    // Load-linked handling
    if (type == RubyRequestType_Load_Linked) {
        Addr line_addr = makeLineAddress(request_address);
        if (!(m_sePrimitives || m_outerOrder) ||
            pkt->req->getOuterOrderGeneration() == m_outerGeneration) {
            llscLoadLinked(line_addr, pkt->req->hasContextId() ?
                pkt->req->contextId() : m_version);
        } else {
            inform("[LLSC-LIFECYCLE] event=late_ll_discard cpu=%d context=%u "
                   "generation=%lu current_generation=%lu line=%#lx\n",
                   m_version, pkt->req->getOuterOrderContext(),
                   pkt->req->getOuterOrderGeneration(), m_outerGeneration,
                   line_addr);
        }
    }

    DPRINTF(RubyHitMiss, "Cache %s at %#x\n",
                         externalHit ? "miss" : "hit",
                         printAddress(request_address));

    // update the data unless it is a non-data-carrying flush
    if (m_ruby_system->getWarmupEnabled()) {
        data.setData(pkt);
    } else if (!pkt->isFlush() && !pkt->isCleanInvalidateRequest()) {
        if ((type == RubyRequestType_LD) ||
            (type == RubyRequestType_IFETCH) ||
            (type == RubyRequestType_RMW_Read) ||
            (type == RubyRequestType_Locked_RMW_Read) ||
            (type == RubyRequestType_Load_Linked) ||
            (type == RubyRequestType_ATOMIC_RETURN)) {

            // For software prefetches, since we've already sent an early
            // response back to the core, we can just ignore this
            if (pkt->cmd.isSWPrefetch()) {
                delete pkt;
                return;
            }

            pkt->setData(
                data.getData(getOffset(request_address), pkt->getSize()));

           if (type == RubyRequestType_ATOMIC_RETURN) {
               DPRINTF(RubySequencer, "ATOMIC RETURN data %s\n", data);
           } else {
               DPRINTF(RubySequencer, "read data %s\n", data);
           }
        } else if (pkt->req->isSwap()) {
            assert(!pkt->isMaskedWrite());
            std::vector<uint8_t> overwrite_val(pkt->getSize());
            pkt->writeData(&overwrite_val[0]);
            pkt->setData(
                data.getData(getOffset(request_address), pkt->getSize()));
            data.setData(&overwrite_val[0],
                         getOffset(request_address), pkt->getSize());
            DPRINTF(RubySequencer, "swap data %s\n", data);
        } else if (pkt->isAtomicOp()) {
            // Set the data in the packet to the old value in the cache
            pkt->setData(
                data.getData(getOffset(request_address), pkt->getSize()));
            DPRINTF(RubySequencer, "AMO original data %s\n", data);
            // execute AMO operation
            (*(pkt->getAtomicOp()))(
                data.getDataMod(getOffset(request_address)));
            DPRINTF(RubySequencer, "AMO new data %s\n", data);
        } else if (type != RubyRequestType_Store_Conditional || llscSuccess) {
            // Types of stores set the actual data here, apart from
            // failed Store Conditional requests
#if RUBY_PROTOCOL_CHI
            if (m_outerOrder && m_haEpBackend && pkt->getSize() == sizeof(uint64_t) &&
                pkt->req->getOuterOrderSeq()) {
                uint64_t previous = 0, guard = 0;
                std::memcpy(&previous, data.getData(getOffset(request_address), 8), 8);
                std::memcpy(&guard, data.getData(8, 8), 8);
                auto permission = m_haPermissions.find(makeLineAddress(request_address));
                if (permission != m_haPermissions.end() && permission->second.isWrite &&
                    permission->second.storePreimageValid) {
                    previous = permission->second.storePrevious;
                    guard = permission->second.storeGuard;
                }
                const auto &req = *pkt->req;
                m_haEpBackend->traceArchitectureStore("APPLY", cc::order::Stream{
                    m_orderSession, req.getOuterOrderCpu(), req.getOuterOrderContext(),
                    req.getOuterOrderGeneration()}, req.getOuterOrderSeq(), request_address,
                    pkt->getLE<uint64_t>(), previous, guard);
            }
#endif
            data.setData(pkt);
            DPRINTF(RubySequencer, "set data %s\n", data);
        }
    }

    // If using the RubyTester, update the RubyTester sender state's
    // subBlock with the recieved data.  The tester will later access
    // this state.
    if (m_usingRubyTester) {
        DPRINTF(RubySequencer, "hitCallback %s 0x%x using RubyTester\n",
                pkt->cmdString(), pkt->getAddr());
        RubyTester::SenderState* testerSenderState =
            pkt->findNextSenderState<RubyTester::SenderState>();
        assert(testerSenderState);
        testerSenderState->subBlock.mergeFrom(data);
    }

    RubySystem *rs = m_ruby_system;
    if (m_ruby_system->getWarmupEnabled()) {
        assert(pkt->req);
        delete pkt;
        rs->m_cache_recorder->enqueueNextFetchRequest();
    } else if (m_ruby_system->getCooldownEnabled()) {
        delete pkt;
        rs->m_cache_recorder->enqueueNextFlushRequest();
    } else {
        // Value/cache mutation is finished. EP retains every registered child
        // ACK independently of this CPU response, including hit/silent stores.
        completeOuterAccess(pkt);
        if (type == RubyRequestType_Load_Linked) {
            tracePhase1LlReturn(pkt,
                pkt->req->getOuterOrderGeneration() == m_outerGeneration);
        } else if (type == RubyRequestType_Store_Conditional) {
            tracePhase1ScReturn(pkt, llscSuccess);
        }
        ruby_hit_callback(pkt);
        testDrainComplete();
    }
}

void
Sequencer::unaddressedCallback(Addr unaddressedReqId,
                               RubyRequestType reqType,
                               const MachineType mach,
                               const Cycles initialRequestTime,
                               const Cycles forwardRequestTime,
                               const Cycles firstResponseTime)
{
    DPRINTF(RubySequencer, "unaddressedCallback ID:%08x type:%d\n",
            unaddressedReqId, reqType);

    switch (reqType) {
      case RubyRequestType_TLBI_EXT_SYNC:
      {
        // This should trigger the CPU to wait for stale translations
        // and send an EXT_SYNC_COMP once complete.

        // Don't look for the ID in our requestTable.
        // It won't be there because we didn't request this Sync
        ruby_stale_translation_callback(unaddressedReqId);
        break;
      }
      case RubyRequestType_TLBI:
      case RubyRequestType_TLBI_SYNC:
      {
        // These signal that a TLBI operation that this core initiated
        // of the respective type (TLBI or Sync) has finished.

        assert(m_UnaddressedRequestTable.find(unaddressedReqId)
               != m_UnaddressedRequestTable.end());

        {
            SequencerRequest &seq_req =
                m_UnaddressedRequestTable.at(unaddressedReqId);
            assert(seq_req.m_type == reqType);

            PacketPtr pkt = seq_req.pkt;

            auto fence = m_orderFences.find(pkt);
            if (fence != m_orderFences.end()) {
                fence->second.tlbiDone = true;
                scheduleOrderWakeup();
            } else {
                ruby_unaddressed_callback(pkt);
            }
        }

        m_UnaddressedRequestTable.erase(unaddressedReqId);
        testDrainComplete();
        break;
      }
      default:
        panic("Unexpected TLBI RubyRequestType");
    }
}

void
Sequencer::completeHitCallback(std::vector<PacketPtr> & mylist)
{
    for (auto& pkt : mylist) {
        // When Ruby is in warmup or cooldown phase, the requests come
        // from the cache recorder. They do not track which port to use
        // and do not need to send the response back
        if (!m_ruby_system->getWarmupEnabled()
                && !m_ruby_system->getCooldownEnabled()) {
            RubyPort::SenderState *ss =
                safe_cast<RubyPort::SenderState *>(pkt->senderState);
            MemResponsePort *port = ss->port;
            assert(port != NULL);

            pkt->senderState = ss->predecessor;

            if (pkt->cmd != MemCmd::WriteReq) {
                // for WriteReq, we keep the original senderState until
                // writeCompleteCallback
                delete ss;
            }

            port->hitCallback(pkt);
            trySendRetries();
        }
    }

    RubySystem *rs = m_ruby_system;
    if (m_ruby_system->getWarmupEnabled()) {
        rs->m_cache_recorder->enqueueNextFetchRequest();
    } else if (m_ruby_system->getCooldownEnabled()) {
        rs->m_cache_recorder->enqueueNextFlushRequest();
    } else {
        testDrainComplete();
    }
}

void
Sequencer::invL1Callback()
{
    // Since L1 invalidate is currently done with paddr = 0
    assert(m_cache_inv_pkt && m_num_pending_invs > 0);

    m_num_pending_invs--;

    if (m_num_pending_invs == 0) {
        std::vector<PacketPtr> pkt_list { m_cache_inv_pkt };
        m_cache_inv_pkt = nullptr;
        completeHitCallback(pkt_list);
    }
}

void
Sequencer::invL1()
{
    int size = m_dataCache_ptr->getNumBlocks();
    DPRINTF(RubySequencer,
            "There are %d Invalidations outstanding before Cache Walk\n",
            m_num_pending_invs);
    // Walk the cache
    for (int i = 0; i < size; i++) {
        Addr addr = m_dataCache_ptr->getAddressAtIdx(i);
        // Evict Read-only data
        RubyRequestType request_type = RubyRequestType_REPLACEMENT;
        std::shared_ptr<RubyRequest> msg = std::make_shared<RubyRequest>(
            clockEdge(), m_ruby_system->getBlockSizeBytes(), m_ruby_system,
            addr, 0, 0, request_type, RubyAccessMode_Supervisor,
            nullptr);
        DPRINTF(RubySequencer, "Evicting addr 0x%x\n", addr);
        assert(m_mandatory_q_ptr != NULL);
        Tick latency = cyclesToTicks(
            m_controller->mandatoryQueueLatency(request_type));
        m_mandatory_q_ptr->enqueue(msg, clockEdge(), latency,
                                   m_ruby_system->getRandomization(),
                                   m_ruby_system->getWarmupEnabled());
        m_num_pending_invs++;
    }
    DPRINTF(RubySequencer,
            "There are %d Invalidations outstanding after Cache Walk\n",
            m_num_pending_invs);
}

bool
Sequencer::empty() const
{
    return m_RequestTable.empty() &&
           m_UnaddressedRequestTable.empty() && m_outerPending==0 &&
           m_orderFences.empty() && !m_outerReleasesPending && orderDrained() &&
           !m_phase1LlHeld;
}

size_t
Sequencer::exitResponsibilities() const
{
    size_t pending = outstandingCount();
#if RUBY_PROTOCOL_CHI
    if (m_haEpBackend) pending += m_haEpBackend->exitResponsibilities();
#endif
    return pending;
}

RequestStatus
Sequencer::makeRequest(PacketPtr pkt)
{
    if (pkt->req->isOuterFence()) return makeOuterFence(pkt);
    if (pkt->req->hasContextId()) {
        const auto context = pkt->req->contextId();
        if (context < system->threads.size() && system->threads[context])
            m_orderPhysicalCpu = system->threads[context]->cpuId();
        const auto control = phase1Controls.find(pkt->req->contextId());
        if (control != phase1Controls.end()) m_phase1Control = control->second;
    }
    if (m_sePrimitives && !pkt->req->isInstFetch() && pkt->req->hasContextId()) {
        if (m_dataCache_ptr && m_debugContext == -1)
            inform("[LLSC-CONTEXT] seq_cpu=%d context=%d source_socket=%d seq=%s\n",
                m_version, pkt->req->contextId(), m_haSourceSocket, name());
        m_debugContext = pkt->req->contextId();
    }
#if RUBY_PROTOCOL_CHI
    // A younger speculative LL must not replace the reservation of an older
    // HA legacy LL/SC parked on the Home/base-read handshake. Token mode already
    // serializes this through its primitive continuation.
    if (m_haEpBackend && m_haEpBackend->haEndpointEnabled() &&
        !m_outerTokenMode && pkt->isLLSC() && pkt->isRead()) {
        for (const auto &line : m_RequestTable)
            for (const auto &request : line.second)
                if (request.pkt->isLLSC()) {
                    if (!m_outerRetryEvent.scheduled())
                        schedule(m_outerRetryEvent, curTick() + 1000);
                    return RequestStatus_BufferFull;
                }
    }
    if(!pkt->req->isMemMgmt() && m_haEpBackend && m_haEpBackend->haInvalidationPending(makeLineAddress(pkt->getAddr()))) {
        if(!m_outerRetryEvent.scheduled()) schedule(m_outerRetryEvent,curTick()+1000);
        return RequestStatus_BufferFull;
    }
    if((m_outerTokenMode || m_outerOrder || m_sePrimitives) &&
       !pkt->req->isInstFetch() && !pkt->req->isMemMgmt()) {
        const int context=pkt->req->hasContextId() ? pkt->req->contextId():m_version;
        if(m_outerContext!=-1 && m_outerContext!=context) {
            advanceContextGeneration("request_context_fallback");
        }
        m_outerContext=context;
        if ((m_sePrimitives || m_outerOrder) && !pkt->req->getOuterOrderGeneration())
            pkt->req->setOuterOrder(0, m_orderPhysicalCpu, context, m_outerGeneration);
        // A local ordinary read is not an owner release. DSM reads still end
        // the pair: waiting for a remote handshake while holding its turn can
        // otherwise form a circular wait.
        const bool sc=pkt->isLLSC() && pkt->isWrite() &&
            m_outerReservation.line==makeLineAddress(pkt->getAddr());
        const bool localRead = sePreserveLocalRead(m_outerContext == context,
            pkt->isRead(), pkt->isWrite(), pkt->isLLSC(), pkt->isAtomicOp(),
            pkt->req->isInstFetch(), m_haEpBackend &&
                m_haEpBackend->isDsmAddrCrossNode(makeLineAddress(pkt->getAddr())),
            pkt->req->isReadModifyWrite() || pkt->req->isLockedRMW() ||
                pkt->req->isHTMCmd() || pkt->req->isMemMgmt());
        if(!sc && !localRead && m_outerReservation.valid) releaseOuterMonitor(pkt->isLLSC() ? 1:0,
            pkt->isLLSC() ? "new_ll" : "unrelated_data", pkt);
    }
    // Park before mandatoryQueue, permission acquisition and every atomicPartial
    // site. No line TBE is held, so a destructive self recall remains snoop-safe.
    if((m_sePrimitives || m_outerOrder) && m_haEpBackend &&
       m_haEpBackend->isDsmAddrCrossNode(makeLineAddress(pkt->getAddr())) &&
       (pkt->isAtomicOp() || (m_outerTokenMode && pkt->isLLSC()))) {
        if(m_outerPending>=64 || m_outerLines.count(makeLineAddress(pkt->getAddr())) ||
           m_RequestTable.count(makeLineAddress(pkt->getAddr())) ||
           (pkt->isLLSC() && pkt->isRead() && m_outerReservePending))
            return RequestStatus_BufferFull;
        UBAtomicReqBody desc;
        desc.monitor.cpu=m_version;
        desc.monitor.context=m_outerContext<0 ? m_version:m_outerContext;
        desc.monitor.generation=m_outerGeneration;
        desc.size=pkt->getSize();
        if(pkt->isAtomicOp()) {
            const auto &typed=pkt->req->getAtomicDescriptor();
            fatal_if(!typed.valid,"DSM atomic instruction has no typed descriptor");
            desc.op=static_cast<AtomicOp>(typed.op);
            desc.order=static_cast<AtomicOrder>(typed.order);
            desc.failureOrder=static_cast<AtomicOrder>(typed.failureOrder);
            desc.compare=typed.compare; desc.operand=typed.operand;
        } else if(pkt->isWrite()) {
            desc.op=AtomicOp::StoreConditional;
            desc.order=pkt->req->isRelease() ? AtomicOrder::Release : AtomicOrder::Relaxed;
            for(unsigned n=0;n<pkt->getSize();++n)
                desc.operand|=uint64_t(pkt->getConstPtr<uint8_t>()[n])<<(8*n);
            if(m_outerReservation.valid && m_outerReservation.line==makeLineAddress(pkt->getAddr())) {
                desc.reservationId=m_outerReservation.token;
                desc.reservationEpoch=m_outerReservation.epoch;
            }
        } else {
            if(curTick()<m_outerLLAfter) {
                if(!m_outerRetryEvent.scheduled()) schedule(m_outerRetryEvent,m_outerLLAfter);
                return RequestStatus_BufferFull;
            }
            desc.op=AtomicOp::ReserveRead;
            desc.order=pkt->req->isAcquire() ? AtomicOrder::Acquire : AtomicOrder::Relaxed;
        }
        const uint64_t invocation=m_outerInvocation+1;
        const Addr address=pkt->getAddr();
        if (!prepareOuterAccess(pkt)) return RequestStatus_BufferFull;
        const bool accepted=m_haEpBackend->submitOuterAtomic(address,m_haSourceSocket,desc,
            [this,pkt,desc,invocation,address](const UBAtomicRespBody &result) {
                // EP refines didWrite/acquire/release from the real outcome
                // (including CAS failureOrder) before invoking this callback.
                if (desc.op == AtomicOp::ReserveRead && m_phase1LlArmed) {
                    m_phase1HeldTokenKnown = true;
                    m_phase1HeldToken = result.reservationId;
                    m_phase1HeldEpoch = result.committedEpoch;
                    m_outerReservation = {makeLineAddress(address),result.reservationId,
                        result.committedEpoch,false,result.sessionId,result.requestId,
                        result.turnGeneration,desc.monitor.generation,desc.monitor.context};
                    m_phase1Control.token = result.reservationId;
                    m_phase1Control.epoch = result.committedEpoch;
                    phase1Controls[desc.monitor.context] = m_phase1Control;
                }
                auto finish = [this,pkt,desc,invocation,address,result] {
                if(desc.op==AtomicOp::StoreConditional) {
                    llscCause(address, "sc_return", result.success, unsigned(result.status), "token_home");
                    pkt->req->setExtraData(result.success ? 1 : 0);
                    if(result.success) { m_outerFailures=0; m_outerLLAfter=0; }
                    else {
                        m_outerFailures=std::min(m_outerFailures+1,6U);
                        m_outerLLAfter=curTick()+(68000ULL<<m_outerFailures)+(invocation%17)*100;
                    }
                } else {
                    uint8_t bytes[8]{};
                    for(unsigned i=0;i<desc.size;++i) bytes[i]=result.oldValue>>(8*i);
                    pkt->setData(bytes);
                    if(desc.op==AtomicOp::ReserveRead) {
                        m_outerReservePending=false;
                        const bool revoked=m_outerCancelled || result.status==AtomicStatus::Cancelled ||
                            !atomicMonitorMatches(desc.monitor.cpu, desc.monitor.context,
                                                  desc.monitor.generation) ||
                            m_outerRevokeTombstones.erase({result.reservationId,result.committedEpoch});
                        m_outerReservation={makeLineAddress(address),result.reservationId,
                            result.committedEpoch,!revoked,result.sessionId,result.requestId,
                            result.turnGeneration,desc.monitor.generation,desc.monitor.context};
                        llscCause(address, "ll_return", -1, unsigned(result.status), revoked ? "cancelled_ll" : "token_home");
                        m_outerCancelled=false;
                        if(revoked && result.reservationId) {
                            if (!m_phase1Control.releaseTraced) {
                                m_outerReservation.valid=true; releaseOuterMonitor(0);
                            }
                        }
                        tracePhase1LlReturn(pkt, !revoked, result.reservationId,
                                            result.committedEpoch);
                    }
                }
                inform("[ATOMIC-CPU] session=%lu socket=%d contextGeneration=%lu node=%d phase=RETURN tick=%lu cpu=%d invocation=%lu "
                       "line=%#lx offset=%u size=%u op=%u old=%lu success=%u token=%lu epoch=%lu\n",m_orderSession,m_haSourceSocket,desc.monitor.generation,m_haEpBackend->nodeId(),curTick(),m_version,
                       invocation,makeLineAddress(address),unsigned(address&63),unsigned(desc.size),unsigned(desc.op),result.oldValue,result.success,result.reservationId,result.committedEpoch);
                m_outerLines.erase(makeLineAddress(address));
                if (desc.op == AtomicOp::StoreConditional)
                    tracePhase1ScReturn(pkt, result.success);
                --m_outerPending; --m_outstanding_count;
                completeOuterAccess(pkt);
                ruby_hit_callback(pkt);
                trySendRetries();
                testDrainComplete();
                };
                if (desc.op != AtomicOp::ReserveRead ||
                    !deferPhase1Ll(pkt, finish)) finish();
            }, [&] {
                cc::order::Stamp stamp;
                stamp.stream={m_orderSession, pkt->req->getOuterOrderCpu(),
                    pkt->req->getOuterOrderContext(), pkt->req->getOuterOrderGeneration()};
                stamp.seq=pkt->req->getOuterOrderSeq();
                stamp.domain=m_orderWideISH ? cc::order::Domain::Inner : cc::order::Domain::Outer;
                return stamp;
            }());
        if(!accepted) return RequestStatus_BufferFull;
        if(desc.op==AtomicOp::StoreConditional) m_outerReservation.valid=false;
        ++m_outerInvocation; ++m_outerPending; ++m_outstanding_count;
        m_outerLines.insert(makeLineAddress(address));
        if(desc.op==AtomicOp::ReserveRead) {
            tracePhase1LlIssue(pkt);
            m_outerReservePending=true;
            m_outerPendingLLLine=makeLineAddress(address);
            m_outerPendingLLGeneration=desc.monitor.generation;
            m_outerPendingLLContext=desc.monitor.context;
        }
        inform("[ATOMIC-CPU] session=%lu socket=%d contextGeneration=%lu node=%d phase=INVOKE tick=%lu cpu=%d invocation=%lu "
               "line=%#lx offset=%u op=%u size=%u compare=%lu operand=%lu\n",m_orderSession,m_haSourceSocket,desc.monitor.generation,m_haEpBackend->nodeId(),curTick(),m_version,
                invocation,makeLineAddress(address),unsigned(address&63),unsigned(desc.op),unsigned(desc.size),desc.compare,desc.operand);
        return RequestStatus_Issued;
    }
#endif
    if(m_outerLines.count(makeLineAddress(pkt->getAddr()))) return RequestStatus_Aliased;
    // HTM abort signals must be allowed to reach the Sequencer
    // the same cycle they are issued. They cannot be retried.
    if ((m_outstanding_count >= m_max_outstanding_requests) &&
        !pkt->req->isHTMAbort()) {
        return RequestStatus_BufferFull;
    }

    RubyRequestType primary_type = RubyRequestType_NULL;
    RubyRequestType secondary_type = RubyRequestType_NULL;

    if (pkt->isLLSC()) {
        // LL/SC instructions need to be handled carefully by the cache
        // coherence protocol to ensure they follow the proper semantics. In
        // particular, by identifying the operations as atomic, the protocol
        // should understand that migratory sharing optimizations should not
        // be performed (i.e. a load between the LL and SC should not steal
        // away exclusive permission).
        //
        // The following logic works correctly with the semantics
        // of armV8 LDEX/STEX instructions.
        const ProtocolInfo &protocol_info = m_ruby_system->getProtocolInfo();

        if (pkt->isWrite()) {
            DPRINTF(RubySequencer, "Issuing SC\n");
            primary_type = RubyRequestType_Store_Conditional;
            if (protocol_info.getUseSecondaryStoreConditional()) {
                secondary_type = RubyRequestType_Store_Conditional;
            } else {
                secondary_type = RubyRequestType_ST;
            }
        } else {
            DPRINTF(RubySequencer, "Issuing LL\n");
            assert(pkt->isRead());
            primary_type = RubyRequestType_Load_Linked;
            if (protocol_info.getUseSecondaryLoadLinked()) {
                secondary_type = RubyRequestType_Load_Linked;
            } else {
                secondary_type = RubyRequestType_LD;
            }
        }
    } else if (pkt->req->isLockedRMW()) {
        //
        // x86 locked instructions are translated to store cache coherence
        // requests because these requests should always be treated as read
        // exclusive operations and should leverage any migratory sharing
        // optimization built into the protocol.
        //
        if (pkt->isWrite()) {
            DPRINTF(RubySequencer, "Issuing Locked RMW Write\n");
            primary_type = RubyRequestType_Locked_RMW_Write;
        } else {
            DPRINTF(RubySequencer, "Issuing Locked RMW Read\n");
            assert(pkt->isRead());
            primary_type = RubyRequestType_Locked_RMW_Read;
        }
        secondary_type = RubyRequestType_ST;
    } else if (pkt->req->isTlbiCmd()) {
        primary_type = secondary_type = tlbiCmdToRubyRequestType(pkt);
        DPRINTF(RubySequencer, "Issuing TLBI\n");
#if RUBY_PROTOCOL_CHI
    } else if (pkt->isAtomicOp()) {
        if (pkt->req->isAtomicReturn()){
            DPRINTF(RubySequencer, "Issuing ATOMIC RETURN \n");
            primary_type = secondary_type =
                           RubyRequestType_ATOMIC_RETURN;
        } else {
            DPRINTF(RubySequencer, "Issuing ATOMIC NO RETURN\n");
            primary_type = secondary_type =
                           RubyRequestType_ATOMIC_NO_RETURN;

        }
#endif
    } else if (pkt->req->hasNoAddr()) {
        primary_type = secondary_type = RubyRequestType_hasNoAddr;
    } else {
        //
        // Q2: Check for uncacheable requests (e.g., device memory,
        // non-cacheable pages mapped with cacheable=False).  These use
        // the same LD/ST/IFETCH types as cacheable requests so they
        // flow through the CHI protocol for correct address routing.
        // The CHI protocol's alloc_on_* parameters on each cache
        // controller control whether uncacheable data is cached.
        //
        bool uncacheable = pkt->req->isUncacheable();

        if (uncacheable) {
            DPRINTF(RubySequencer, "UNCACHEABLE request for addr %#x\n",
                    pkt->getAddr());
        }

        //
        // To support SwapReq, we need to check isWrite() first: a SwapReq
        // should always be treated like a write, but since a SwapReq implies
        // both isWrite() and isRead() are true, check isWrite() first here.
        //
        if (pkt->isWrite()) {
            //
            // Note: M5 packets do not differentiate ST from RMW_Write
            //
            primary_type = secondary_type = RubyRequestType_ST;
        } else if (pkt->isRead()) {
            // hardware transactional memory commands
            if (pkt->req->isHTMCmd()) {
                primary_type = secondary_type = htmCmdToRubyRequestType(pkt);
            } else if (pkt->req->isInstFetch()) {
                primary_type = secondary_type = RubyRequestType_IFETCH;
            } else {
                if (pkt->req->isReadModifyWrite()) {
                    primary_type = RubyRequestType_RMW_Read;
                    secondary_type = RubyRequestType_ST;
                } else {
                    primary_type = secondary_type = RubyRequestType_LD;
                }
            }
        } else if (pkt->isFlush() || pkt->isCleanInvalidateRequest()) {
            primary_type = secondary_type = RubyRequestType_FLUSH;
        } else if (pkt->cmd == MemCmd::MemSyncReq) {
            primary_type = secondary_type = RubyRequestType_REPLACEMENT;
            assert(!m_cache_inv_pkt);
            m_cache_inv_pkt = pkt;
            invL1();
        } else {
            panic("Cannot convert packet [%s] to ruby request\n",
                  pkt->print());
        }
    }

    // Check if the line is blocked for a Locked_RMW
    if (!pkt->req->isMemMgmt() &&
        m_controller->isBlocked(makeLineAddress(pkt->getAddr())) &&
        (primary_type != RubyRequestType_Locked_RMW_Write)) {
        // Return that this request's cache line address aliases with
        // a prior request that locked the cache line. The request cannot
        // proceed until the cache line is unlocked by a Locked_RMW_Write
        return RequestStatus_Aliased;
    }

    if (!prepareOuterAccess(pkt)) return RequestStatus_BufferFull;
    if (pkt->isLLSC() && pkt->isRead()) tracePhase1LlIssue(pkt);
#if RUBY_PROTOCOL_CHI
    if (m_outerOrder && m_haEpBackend && pkt->isWrite() && !pkt->isLLSC() &&
        !pkt->isAtomicOp() && pkt->req->getOuterOrderSeq()) {
        const auto &r = *pkt->req;
        const cc::order::Stream s{m_orderSession, r.getOuterOrderCpu(),
            r.getOuterOrderContext(), r.getOuterOrderGeneration()};
        const auto *bytes = pkt->getConstPtr<uint8_t>();
        m_haEpBackend->receiveOuterStoreData(s, r.getOuterOrderSeq(), pkt->getAddr(),
            std::vector<uint8_t>(bytes, bytes + pkt->getSize()),
            [this, pkt, primary_type, secondary_type](const std::vector<uint8_t> &payload) {
                fatal_if(payload.size() != pkt->getSize(), "Store payload size changed");
                pkt->setData(payload.data());
                const auto status = insertRequest(pkt, primary_type, secondary_type);
                fatal_if(status != RequestStatus_Ready && status != RequestStatus_Aliased,
                         "Admitted store payload lost its reserved request slot");
                if (status == RequestStatus_Ready) issueRequest(pkt, secondary_type);
            });
        return RequestStatus_Issued;
    }
#endif
    RequestStatus status = insertRequest(pkt, primary_type, secondary_type);

    // It is OK to receive RequestStatus_Aliased, it can be considered Issued
    if (status != RequestStatus_Ready && status != RequestStatus_Aliased)
        return status;
    // non-aliased with any existing request in the request table, just issue
    // to the cache
    if (status != RequestStatus_Aliased)
        issueRequest(pkt, secondary_type);

    // TODO: issue hardware prefetches here
    return RequestStatus_Issued;
}

void
Sequencer::issueRequest(PacketPtr pkt, RubyRequestType secondary_type)
{
    assert(pkt != NULL);
    ContextID proc_id = pkt->req->hasContextId() ?
        pkt->req->contextId() : InvalidContextID;

    ContextID core_id = coreId();

    // If valid, copy the pc to the ruby request
    Addr pc = 0;
    if (pkt->req->hasPC()) {
        pc = pkt->req->getPC();
    }

    int blk_size = m_ruby_system->getBlockSizeBytes();

    // check if the packet has data as for example prefetch and flush
    // requests do not
    std::shared_ptr<RubyRequest> msg;
    if (pkt->req->isMemMgmt()) {
        msg = std::make_shared<RubyRequest>(clockEdge(), blk_size,
                                            m_ruby_system,
                                            pc, secondary_type,
                                            RubyAccessMode_Supervisor, pkt,
                                            proc_id, core_id);

        DPRINTFR(ProtocolTrace, "%15s %3s %10s%20s %6s>%-6s %s\n",
                curTick(), m_version, "Seq", "Begin", "", "",
                RubyRequestType_to_string(secondary_type));

        if (pkt->req->isTlbiCmd()) {
            msg->m_isTlbi = true;
            switch (secondary_type) {
              case RubyRequestType_TLBI_EXT_SYNC_COMP:
                msg->m_tlbiTransactionUid = pkt->req->getExtraData();
                break;
              case RubyRequestType_TLBI:
              case RubyRequestType_TLBI_SYNC:
                msg->m_tlbiTransactionUid = \
                    getCurrentUnaddressedTransactionID();
                break;
              default:
                panic("Unexpected TLBI RubyRequestType");
            }
            DPRINTF(RubySequencer, "Issuing TLBI %016x\n",
                    msg->m_tlbiTransactionUid);
        }
    } else {
        msg = std::make_shared<RubyRequest>(clockEdge(), blk_size,
                                            m_ruby_system,
                                            pkt->getAddr(), pkt->getSize(),
                                            pc, secondary_type,
                                            RubyAccessMode_Supervisor, pkt,
                                            PrefetchBit_No, proc_id, core_id);

        if (pkt->isAtomicOp() &&
            ((secondary_type == RubyRequestType_ATOMIC_RETURN) ||
             (secondary_type == RubyRequestType_ATOMIC_NO_RETURN))){
            // Create the blocksize, access mask and atomicops
            uint32_t offset = getOffset(pkt->getAddr());
            std::vector<std::pair<int,AtomicOpFunctor*>> atomicOps;
            atomicOps.push_back(std::make_pair<int,AtomicOpFunctor*>
                                (offset, pkt->getAtomicOp()));

            msg->setWriteMask(offset, pkt->getSize(), atomicOps);
        }

        DPRINTFR(ProtocolTrace, "%15s %3s %10s%20s %6s>%-6s %#x %s\n",
                curTick(), m_version, "Seq", "Begin", "", "",
                printAddress(msg->getPhysicalAddress()),
                RubyRequestType_to_string(secondary_type));
    }

    // hardware transactional memory
    // If the request originates in a transaction,
    // then mark the Ruby message as such.
    if (pkt->isHtmTransactional()) {
        msg->m_htmFromTransaction = true;
        msg->m_htmTransactionUid = pkt->getHtmTransactionUid();
    }

    Tick latency = cyclesToTicks(
                        m_controller->mandatoryQueueLatency(secondary_type));
    assert(latency > 0);

    assert(m_mandatory_q_ptr != NULL);
    m_mandatory_q_ptr->enqueue(msg, clockEdge(), latency,
                               m_ruby_system->getRandomization(),
                               m_ruby_system->getWarmupEnabled());
}

template <class KEY, class VALUE>
std::ostream &
operator<<(std::ostream &out, const std::unordered_map<KEY, VALUE> &map)
{
    for (const auto &[key, values] : map) {
        out << "[ " << key << " =";
        for (const auto &seq_req : values) {
            out << " " << RubyRequestType_to_string(seq_req.m_second_type);
        }
        out << " ]";
    }
    return out;
}

void
Sequencer::print(std::ostream& out) const
{
    out << "[Sequencer: " << m_version
        << ", outstanding requests: " << m_outstanding_count
        << ", request table: " << m_RequestTable
        << "]";
}

void
Sequencer::recordRequestType(SequencerRequestType requestType) {
    DPRINTF(RubyStats, "Recorded statistic: %s\n",
            SequencerRequestType_to_string(requestType));
}

void
Sequencer::evictionCallback(Addr address)
{
    // HA node lifetime is observed at the address-selected HN, not at L1.
    invalidateSEEvidence(makeLineAddress(address), "local_eviction");
    llscCause(address, "evict", -1, -1, "local_eviction");
    llscClearMonitor(address);
    ruby_eviction_callback(address);
}

void
Sequencer::incrementUnaddressedTransactionCnt()
{
    m_unaddressedTransactionCnt++;
    // Limit m_unaddressedTransactionCnt to 32 bits,
    // top 32 bits should always be zeroed out
    uint64_t aligned_txid = \
        m_unaddressedTransactionCnt << m_ruby_system->getBlockSizeBits();

    if (aligned_txid > 0xFFFFFFFFull) {
        m_unaddressedTransactionCnt = 0;
    }
}

uint64_t
Sequencer::getCurrentUnaddressedTransactionID() const
{
    return (
        uint64_t(m_version & 0xFFFFFFFF) << 32) |
        (m_unaddressedTransactionCnt << m_ruby_system->getBlockSizeBits()
    );
}

void
Sequencer::revokeOuterReservation(Addr line,uint64_t token,uint64_t epoch)
{
    if(!m_outerTokenMode) return;
    llscCause(line, "token_revoke", -1, -1, "token_control_not_cache_invalidate");
    inform("[ATOMIC-TOKEN] phase=REVOKE_CPU tick=%lu cpu=%d line=%#lx token=%lu epoch=%lu\n",curTick(),m_version,line,token,epoch);
    if(m_outerReservation.line==line && m_outerReservation.token==token &&
        m_outerReservation.epoch==epoch) {
        m_outerReservation.valid=false;
        // Token-only control is NOT a cache invalidation. In particular, an
        // old release Ack arriving during the next LL must not cancel that LL.
    }
    else if(m_outerReservePending) m_outerRevokeTombstones.insert({token,epoch});
    fatal_if(m_outerRevokeTombstones.size()>256,"DSM late-LL revoke table overflow");
}

bool Sequencer::usesOuterAtomic(Addr address) const
{
#if RUBY_PROTOCOL_CHI
    return (m_sePrimitives || m_outerOrder) && m_haEpBackend &&
        m_haEpBackend->isDsmAddrCrossNode(address);
#else
    return false;
#endif
}

bool Sequencer::atomicMonitorMatches(uint32_t cpu,uint32_t context,uint64_t generation) const
{
    return uint32_t(m_version)==cpu && uint32_t(m_outerContext<0 ? m_version:m_outerContext)==context &&
        m_outerGeneration==generation;
}

void
Sequencer::advanceContextGeneration(const char *origin)
{
    const uint64_t old = m_outerGeneration;
    const auto control = phase1Controls.find(m_outerContext);
    if (control != phase1Controls.end()) m_phase1Control = control->second;
    if (m_dataCache_ptr && m_outerContext >= 0 &&
        (m_phase1Control.resumeCpu < 0 ||
         m_orderPhysicalCpu == m_phase1Control.resumeCpu) &&
        m_phase1Control.active && m_phase1Control.llK &&
        !m_phase1Control.clearReported && !m_phase1Control.fresh &&
        !m_phase1Control.oldScReturned) {
        const std::string entry(origin);
        if ((entry == "drain" || entry == "suspend") &&
            m_phase1Control.operation == 3)
            traceMonitor("DRAIN_BEGIN", m_phase1Control.line);
        else if (entry == "suspend" &&
                 (m_phase1Control.operation == 1 || m_phase1Control.operation == 4))
            traceMonitor("CONTEXT_SWITCH", m_phase1Control.line);
        m_phase1Control.cleared = true;
        m_phase1Control.clearReported = true;
        traceMonitor("CONTEXT_CLEAR", m_phase1Control.line);
        phase1Controls[m_outerContext] = m_phase1Control;
    }
    releaseOuterMonitor(2, origin);
    m_localReservation.clear();
    m_sePair.clear();
    if (m_dataCache_ptr) m_dataCache_ptr->clearLockedAll(m_version);
    ++m_outerGeneration;
    inform("[LLSC-LIFECYCLE] event=%s cpu=%d context=%d socket=%d "
           "generation=%lu next_generation=%lu pending_ll=%d pending_release=%lu "
           "tick=%lu\n", origin, m_version, m_outerContext, m_haSourceSocket,
           old, m_outerGeneration, m_outerReservePending,
           m_outerReleasesPending, curTick());
    scheduleOrderWakeup();
}

void
Sequencer::phase1SetControl(int context, unsigned operation,
                            uint64_t round, uint64_t argument)
{
    auto &control = phase1Controls[context];
    if (operation == 9) {
        const int resume_cpu = control.resumeCpu;
        control = Phase1Control{};
        // op9 arms the next round; it is not a context move. Keep the physical
        // CPU that currently owns the migrating context so the duplicated
        // per-socket data Sequencers can each decide whether they own the
        // real DRAIN/CLEAR evidence for this round.
        control.resumeCpu = resume_cpu;
        control.operation = argument;
        control.round = round;
        control.argument = argument;
        control.active = control.operation == 1 || control.operation == 2 ||
                         control.operation == 3 || control.operation == 4 ||
                         control.operation == 7;
    } else if (control.active && control.round == round) {
        control.round = round;
        control.argument = argument;
    }
    for (auto *seq : outerSequencers)
        if (seq->m_outerContext == context || seq->m_debugContext == context)
            seq->m_phase1Control = control;
}

bool
Sequencer::phase1DrainArrive(uint32_t mask, uint32_t seq)
{
    bool ok = true;
    std::set<int> sockets;
    for (auto *seqp : outerSequencers) {
        if (!seqp->m_dataCache_ptr || !seqp->m_haEpBackend)
            continue;
        if (!sockets.insert(seqp->m_haSourceSocket).second)
            continue;
        ok = seqp->m_haEpBackend->sendDrainArrive(
                 mask, seq, seqp->m_haSourceSocket) && ok;
    }
    return ok;
}

void
Sequencer::phase1ContextMigrated(int context, int old_cpu, int new_cpu,
                                 unsigned old_socket, unsigned new_socket)
{
    auto control = phase1Controls.find(context);
    if (control == phase1Controls.end() || !control->second.active) return;
    control->second.resumeCpu = new_cpu;
    int node = -1;
    uint64_t event = 0;
    Sequencer *dest_seq = nullptr;
    for (auto *seq : outerSequencers) {
        if (seq->m_dataCache_ptr && seq->m_orderPhysicalCpu == new_cpu) {
            seq->m_outerContext = context;
            seq->m_debugContext = context;
            seq->m_outerGeneration = std::max(seq->m_outerGeneration,
                                              control->second.generation + 1);
            seq->m_phase1Control = control->second;
            dest_seq = seq;
        }
        if (seq->m_outerContext == context || seq->m_debugContext == context) {
            seq->m_phase1Control = control->second;
            event = std::max(event, ++seq->m_llscEventSeq);
#if RUBY_PROTOCOL_CHI
            if (seq->m_haEpBackend) node = seq->m_haEpBackend->nodeId();
#endif
        }
    }
    // MIGRATION must sort after the source's DRAIN_END and before the
    // destination's RESUME. Both are tagged from their own Sequencer counters,
    // so advance the destination counter past the global maximum and use that
    // value for MIGRATION; the following RESUME then increments it again.
    if (dest_seq) {
        event = std::max(event, dest_seq->m_llscEventSeq) + 1;
        dest_seq->m_llscEventSeq = event;
    }
    const auto &c = control->second;
    // The return hop moves the restored context back to socket0 after the old
    // SC already failed and the fresh pair committed. Only the forward hop is
    // the round's causal MIGRATION boundary; emitting a second one would make
    // the per-round lifecycle evidence ambiguous.
    if (!c.oldScReturned)
    inform("[MONITOR-LIFECYCLE] phase=MIGRATION session=%lu node=%d socket=%u "
           "cpu=%d context=%d contextGeneration=%lu llK=%lu line=%lu token=%lu "
           "epoch=%lu round=%lu old_cpu=%d new_cpu=%d old_socket=%u new_socket=%u "
           "origin=takeover tick=%lu eventSeq=%lu\n",
           std::getenv("M1_SESSION_ID") ? std::strtoull(std::getenv("M1_SESSION_ID"),nullptr,0) : 0,
           node, old_socket, old_cpu, context, c.generation, c.llK, c.line,
           c.token, c.epoch, c.round, old_cpu, new_cpu, old_socket, new_socket,
           curTick(), event);
}

void
Sequencer::phase1DrainClosed(int context)
{
    auto control = phase1Controls.find(context);
    if (control == phase1Controls.end() || !control->second.active ||
        control->second.oldScReturned || control->second.drainClosed)
        return;
    for (auto *seq : outerSequencers) {
        if (!seq->m_dataCache_ptr || seq->m_outerContext != context) continue;
        fatal_if(seq->drainState() != DrainState::Drained ||
                 seq->m_outerReleasesPending || !seq->orderDrained(),
                  "Phase1 drain completed with live requester obligations");
        seq->m_phase1Control = control->second;
        seq->traceMonitor("DRAIN_END", seq->m_phase1Control.line);
        seq->m_phase1Control.drainClosed = true;
        seq->m_phase1Control.resumeCpu = seq->m_orderPhysicalCpu;
        control->second = seq->m_phase1Control;
        break;
    }
}

void
Sequencer::outerFenceRetired(const RequestPtr &request, int context)
{
    if (!request || !request->isOuterFence()) return;
    for (auto *seq : outerSequencers) {
        if (!seq->m_outerOrder || !seq->m_dataCache_ptr || !seq->m_haEpBackend ||
            uint32_t(seq->m_orderPhysicalCpu) != request->getOuterOrderCpu()) continue;
        int node = -1;
#if RUBY_PROTOCOL_CHI
        if (seq->m_haEpBackend) node = seq->m_haEpBackend->nodeId();
#endif
        const auto option = request->getOuterFenceOption();
        const char *domain = option >> 2 == 0 ? "osh" :
            option >> 2 == 3 ? "sy" : "ish";
        const char *access = (option & 3) == 1 ? "ld" :
            (option & 3) == 2 ? "st" : "all";
        inform("[ORDER-FENCE] phase=REGISTER_RETIRE session=%lu node=%d cpu=%u "
               "context=%d contextGeneration=%lu fenceId=%lu cutSeq=%lu "
               "kind=%s domain=%s accessClass=%s tick=%lu eventSeq=%lu\n",
               seq->m_orderSession, node, request->getOuterOrderCpu(), context,
               request->getOuterOrderGeneration(), request->getOuterFenceId(),
               request->getOuterOrderSeq(), request->isOuterDsb() ? "dsb" : "dmb",
                domain, access, curTick(), seq->m_haEpBackend->nextOrderEvent());
    }
}

void
Sequencer::traceMonitor(const char *phase, Addr line, int success,
                         bool installed, uint64_t token, uint64_t epoch)
{
    if (!m_phase1Control.active) return;
    const auto &control = m_phase1Control;
    int node = -1;
#if RUBY_PROTOCOL_CHI
    if (m_haEpBackend) node = m_haEpBackend->nodeId();
#endif
    const char *variant = control.operation == 1 ? "context" :
        control.operation == 2 ? "migration" : control.operation == 3 ? "drain" :
        control.operation == 4 ? "pending-ll" : "context";
    const bool drain_boundary = std::string(phase) == "DRAIN_BEGIN" ||
                                std::string(phase) == "DRAIN_END";
    const char *origin = drain_boundary ? "drain" : control.operation == 2 ? "takeover" :
        control.operation == 3 ? "drain" : "threadcontext";
    const bool old_sc = std::string(phase) == "OLD_SC_RETURN";
    inform("[MONITOR-LIFECYCLE] phase=%s session=%lu node=%d socket=%d cpu=%d "
           "context=%d contextGeneration=%lu llK=%lu line=%lu token=%lu epoch=%lu "
           "round=%lu nextGeneration=%lu success=%d didWrite=%d installed=%d "
           "old=%lu new=%lu pending_release=%lu reason=%s origin=%s "
           "executionCpu=%d executionSocket=%d tick=%lu eventSeq=%lu\n", phase, m_orderSession, node,
           old_sc ? control.issueSocket : m_haSourceSocket,
           old_sc ? control.issueCpu : m_orderPhysicalCpu, m_outerContext, control.generation,
           control.llK, line, token ? token : control.token,
           epoch ? epoch : control.epoch, control.round, m_outerGeneration + 1,
           success, success == 1, installed, control.oldValue,
            success == 1 ? control.newValue : control.oldValue,
            m_outerReleasesPending, variant, origin,
            m_orderPhysicalCpu, m_haSourceSocket, curTick(), ++m_llscEventSeq);
}

void
Sequencer::tracePhase1LlIssue(PacketPtr pkt)
{
    if (!m_phase1Control.active || !pkt->req->hasContextId()) return;
    auto &control = m_phase1Control;
    if (control.llInvoked == pkt->id) return;
    control.llInvoked = pkt->id;
    control.fresh = control.oldScReturned;
    control.llK = ++m_llscEventSeq;
    control.generation = m_outerGeneration;
    control.issueCpu = m_orderPhysicalCpu;
    control.issueSocket = m_haSourceSocket;
    control.line = makeLineAddress(pkt->getAddr());
    control.token = control.epoch = 0;
    if (!control.fresh && control.operation != 7)
        traceMonitor("LL_ISSUE", control.line);
    phase1Controls[pkt->req->contextId()] = control;
}

void
Sequencer::tracePhase1LlReturn(PacketPtr pkt, bool installed,
                               uint64_t token, uint64_t epoch)
{
    if (!m_phase1Control.active) return;
    auto &control = m_phase1Control;
    control.token = token;
    control.epoch = epoch;
    control.oldValue = 0;
    for (unsigned i = 0; i < std::min(pkt->getSize(), unsigned(8)); ++i)
        control.oldValue |= uint64_t(pkt->getConstPtr<uint8_t>()[i]) << (8 * i);
    traceMonitor(control.operation == 7 ? "B_LL_RETURN" : control.fresh ?
        "FRESH_LL_RETURN" : installed ? "LL_RETURN" : "LATE_LL_RETURN",
        control.line, -1, installed, token, epoch);
    control.returnTraced = true;
    // Packet::id defaults to the Request allocation address, not a monotonic
    // invocation identifier. Only suppress retries while this LL is pending;
    // a later fresh LL may legitimately reuse the retired Request address.
    control.llInvoked = 0;
    phase1Controls[pkt->req->contextId()] = control;
}

void
Sequencer::tracePhase1ScReturn(PacketPtr pkt, bool success)
{
    if (!m_phase1Control.active) return;
    auto &control = m_phase1Control;
    control.newValue = control.oldValue;
    if (success) {
        control.newValue = 0;
        for (unsigned i = 0; i < std::min(pkt->getSize(), unsigned(8)); ++i)
            control.newValue |= uint64_t(pkt->getConstPtr<uint8_t>()[i]) << (8 * i);
    }
    traceMonitor(control.operation == 7 ? "B_SC_RETURN" : control.fresh ?
        "FRESH_SC_RETURN" : "OLD_SC_RETURN", control.line, success);
    if (!control.fresh) control.oldScReturned = true;
    phase1Controls[pkt->req->contextId()] = control;
}

void
Sequencer::printOrderCpuState(bool final) const
{
    int node = -1;
#if RUBY_PROTOCOL_CHI
    if (m_haEpBackend) node = m_haEpBackend->nodeId();
#endif
    inform("[CPU-STATE] controller=cpu node=%d socket=%d cpu=%d final=%d "
           "cpu_pending=%d cpu_pending_atomics=%lu pending_release=%lu "
           "pending_fences=%lu pending_ordinary=%lu pending_ll=%d "
           "context=%d contextGeneration=%lu tick=%lu\n", node,
           m_haSourceSocket, m_orderPhysicalCpu,
           final, outstandingCount(), m_outerPending,
           m_outerReleasesPending, m_orderFences.size(), m_RequestTable.size(),
           m_outerReservePending || bool(m_phase1LlHeld), m_outerContext,
           m_outerGeneration, curTick());
}

void
Sequencer::contextLifecycle(int context, const char *origin)
{
    for (auto *seq : outerSequencers) {
        if ((seq->m_sePrimitives || seq->m_outerOrder) &&
            (seq->m_outerContext == context || seq->m_debugContext == context))
            seq->advanceContextGeneration(origin);
    }
}

bool
Sequencer::monitorGenerationCurrent(const RequestPtr &request)
{
    if (!request || !request->getOuterOrderGeneration()) return true;
    for (auto *seq : outerSequencers) {
        if (seq->m_dataCache_ptr &&
            uint32_t(seq->m_orderPhysicalCpu) == request->getOuterOrderCpu())
            return uint32_t(seq->m_outerContext) == request->getOuterOrderContext() &&
                seq->m_outerGeneration == request->getOuterOrderGeneration();
    }
    return false;
}

bool
Sequencer::armPhase1PendingLl(int context, uint64_t round, int cpu)
{
    for (auto *seq : outerSequencers) {
        if (seq->m_dataCache_ptr && (seq->m_sePrimitives || seq->m_outerOrder) &&
            (seq->m_outerContext == context || seq->m_debugContext == context)) {
            if (seq->m_phase1LlArmed || seq->m_phase1LlHeld) return false;
            seq->m_phase1LlArmed = true;
            seq->m_phase1LlRound = round;
            seq->m_phase1LlCpu = cpu;
            return true;
        }
    }
    return false;
}

bool
Sequencer::releasePhase1PendingLl(int context)
{
    for (auto *seq : outerSequencers) {
        if (seq->m_outerContext == context && seq->m_phase1LlHeld) {
            seq->m_phase1LlRelease = true;
            seq->scheduleOrderWakeup();
            return true;
        }
    }
    return false;
}

bool
Sequencer::deferPhase1Ll(PacketPtr pkt, std::function<void()> completion)
{
    if (!m_phase1LlArmed || !pkt->isLLSC() || !pkt->isRead()) return false;
    m_phase1LlArmed = false;
    fatal_if(bool(m_phase1LlHeld), "Second held Phase1 LL response");
    m_phase1LlHeld = std::move(completion);
    traceMonitor("LL_PENDING", makeLineAddress(pkt->getAddr()), -1, false);
    exitSimLoopNow("order-control:pending-ll:" + std::to_string(m_phase1LlRound) +
                   ":" + std::to_string(m_phase1LlCpu));
    return true;
}

void
Sequencer::squashOuterOrder(const RequestPtr &request, bool pendingResponse)
{
    if (!request || !request->getOuterOrderSeq() || request->isOuterFence()) return;
    request->squashOuterOrder();
    // For in-flight CHI, seal at the response, after all causal children have
    // had a chance to bind. A rejected direct atomic has no response to wait for.
    if (pendingResponse) return;
#if RUBY_PROTOCOL_CHI
    for (auto *seq : outerSequencers) {
        if (seq->m_outerOrder && seq->m_haEpBackend &&
            uint32_t(seq->m_orderPhysicalCpu) == request->getOuterOrderCpu()) {
            cc::order::Stream stream{seq->m_orderSession,
                request->getOuterOrderCpu(), request->getOuterOrderContext(),
                request->getOuterOrderGeneration()};
            const bool direct = request->isAtomic() ||
                (seq->m_outerTokenMode && request->isLLSC());
            seq->m_haEpBackend->cancelOuterAccess(stream,
                request->getOuterOrderSeq(), !direct);
            seq->scheduleOrderWakeup();
        }
    }
#endif
}

void
Sequencer::setOuterOrderCpu(int cpu)
{
    fatal_if(cpu < 0, "Invalid physical CPU id for outer order");
    m_orderPhysicalCpu = cpu;
}

void Sequencer::observeLLSCLockflag(int context, int value)
{
    for(auto *seq:outerSequencers)
        if(seq->m_debugContext==context || seq->m_outerContext==context) seq->m_debugLockflag=value;
}

void Sequencer::clearOuterMonitorContext(int context, const char *origin,
    Addr pc, Addr requestPa, const char *cmd, int oldLockflag, int newLockflag)
{
    // O3 commits an older STXR's LOCKFLAG=0 after a younger LL was issued.
    // That architectural bookkeeping write has no LL identity and cannot
    // release the younger reservation. Real CLREX/exception/context entries
    // have explicit origins; SC consumption happens at its own endpoint.
    if (std::string(origin)=="lockflag_clear") return;
    for(auto *seq:outerSequencers) {
        if (seq->m_debugContext == context || seq->m_outerContext == context)
            seq->m_debugLockflag = newLockflag;
        if(seq->m_outerContext==context && std::string(origin)!="snoop")
            seq->releaseOuterMonitor(0, origin, nullptr,
                pc, requestPa, cmd, oldLockflag, newLockflag);
        if (seq->m_localReservation.context==context) {
            if (std::string(origin)=="snoop") seq->m_localReservation.invalidate(
                seq->makeLineAddress(requestPa));
            else seq->m_localReservation.clear();
        }
        // A real snoop preserves the returned legacy pair until its SC
        // endpoint. CLREX/context/drain terminate it instead.
        if (seq->m_sePair.context == context && std::string(origin) != "snoop")
            seq->m_sePair.clear();
    }
}

void Sequencer::recordFailedExclusive(int context,Addr address, int lockflag, Addr linkedPa, Addr pc)
{
    for(auto *seq:outerSequencers) {
        if (!seq->m_dataCache_ptr || (seq->m_debugContext != context &&
            seq->m_outerContext != context)) continue;
        if (context < seq->system->threads.size() && seq->system->threads[context] &&
            seq->m_orderPhysicalCpu != seq->system->threads[context]->cpuId()) continue;
        const auto control = phase1Controls.find(context);
        if (control != phase1Controls.end()) seq->m_phase1Control = control->second;
        if (seq->m_phase1Control.active) {
            seq->traceMonitor(seq->m_phase1Control.operation == 7 ? "B_SC_RETURN" :
                seq->m_phase1Control.fresh ? "FRESH_SC_RETURN" : "OLD_SC_RETURN",
                seq->m_phase1Control.line, false);
            seq->m_phase1Control.oldScReturned = true;
            phase1Controls[context] = seq->m_phase1Control;
        }
        if (seq->llscDebugTarget(address) && (seq->m_debugContext == context || seq->m_outerContext == context)) {
            const char *skip = seq->m_outerTokenMode ? "token_mode" :
                !seq->m_sePair.matches(seq->makeLineAddress(address), context) ? "not_linked" :
                !seq->m_sePair.invalidated ? "invalidated_bit_unset" : "none";
            seq->m_debugLockflag = lockflag;
            seq->llscCause(address, "sc_local_reject", 0, -1, "isa_local_monitor", std::string(skip)=="none", skip);
            inform("[LLSC-ISA] context=%d seq_cpu=%d request_pa=%#lx linked_pa=%#lx pc=%#lx lockflag=%d\n",
                context, seq->m_version, address, linkedPa, pc, lockflag);
        }
        seq->consumeSEEvidence(seq->makeLineAddress(address), context, false);
    }
}

void Sequencer::releaseOuterMonitor(unsigned reason, const char *origin, PacketPtr pkt,
    Addr pc, Addr requestPa, const char *cmd, int oldLockflag, int newLockflag)
{
#if RUBY_PROTOCOL_CHI
    if(!m_outerTokenMode || !m_haEpBackend || (!m_outerReservation.valid && !m_outerReservePending)) return;
    if (!m_outerReservation.valid && m_outerReservePending && m_outerCancelled) return;
    UBReservationReleaseBody r;
    r.monitor.cpu=m_version;
    r.monitor.context=m_outerReservePending ? m_outerPendingLLContext : m_outerReservation.context;
    r.monitor.generation=m_outerReservePending ? m_outerPendingLLGeneration : m_outerReservation.generation;
    r.reason=static_cast<ReservationReleaseReason>(reason);
    const Addr line=m_outerReservePending ? m_outerPendingLLLine:m_outerReservation.line;
    if (pkt) { pc=pkt->req->hasPC() ? pkt->req->getPC() : 0; requestPa=pkt->getAddr(); cmd=pkt->cmdString().c_str(); }
    inform("[LLSC-CANCEL] phase=before node=%d socket=%d seq_cpu=%d context=%d generation=%lu "
        "line=%#lx session=%lu ll_req_id=%lu token=%lu token_epoch=%lu turn_generation=%lu "
        "origin=%s pc=%#lx request_pa=%#lx request_cmd=%s valid_before=%d reserve_pending=%d "
        "pending_ll_line=%#lx reason=%u old_lockflag=%d new_lockflag=%d\n", m_haEpBackend->nodeId(),
        m_haSourceSocket,m_version,r.monitor.context,m_outerGeneration,line,m_outerReservation.session,
        m_outerReservation.llReqId,m_outerReservation.token,m_outerReservation.epoch,m_outerReservation.turnGeneration,
        origin,pc,requestPa,cmd,m_outerReservation.valid,m_outerReservePending,m_outerPendingLLLine,reason,oldLockflag,newLockflag);
    if (llscDebugTarget(line)) {
        auto &d=m_llscDebug[makeLineAddress(line)];
        ++d.owner_releases;
        d.ll_cancelled += m_outerReservePending && !m_outerCancelled;
    }
    if(m_outerReservation.valid || (m_outerReservePending && m_phase1HeldTokenKnown)) {
        r.sessionId=m_outerReservation.session; r.llReqId=m_outerReservation.llReqId;
        r.token=m_outerReservation.token; r.tokenEpoch=m_outerReservation.epoch;
        r.turnGeneration=m_outerReservation.turnGeneration;
    }
    m_outerReservation.valid=false;
    if(m_outerReservePending) m_outerCancelled=true;
    ++m_outerReleasesPending;
    const bool trace = m_phase1Control.active && m_phase1Control.cleared &&
        !m_phase1Control.releaseTraced && !m_phase1Control.fresh;
    if (trace) {
        m_phase1Control.releaseTraced = true;
        m_phase1Control.token = r.token;
        m_phase1Control.epoch = r.tokenEpoch;
        traceMonitor("RELEASE_SEND", line, -1, false, r.token, r.tokenEpoch);
        phase1Controls[m_outerContext] = m_phase1Control;
    }
    const auto traceControl = m_phase1Control;
    m_haEpBackend->releaseOuterReservation(line,m_haSourceSocket,r,
        [this, trace, traceControl, line, r] {
            assert(m_outerReleasesPending);
            --m_outerReleasesPending;
            if (trace) {
                auto current = m_phase1Control;
                m_phase1Control = traceControl;
                traceMonitor("RELEASE_ACK", line, -1, false, r.token, r.tokenEpoch);
                m_phase1Control = current;
            }
            scheduleOrderWakeup();
        });
    scheduleOrderWakeup();
    inform("[LLSC-CANCEL] phase=after node=%d socket=%d seq_cpu=%d context=%d generation=%lu line=%#lx "
        "session=%lu ll_req_id=%lu token=%lu token_epoch=%lu turn_generation=%lu origin=%s cancelled_after=%d\n",
        m_haEpBackend->nodeId(),m_haSourceSocket,m_version,r.monitor.context,m_outerGeneration,line,
        r.sessionId,r.llReqId,r.token,r.tokenEpoch,r.turnGeneration,origin,m_outerCancelled);
    m_outerFailures=0; m_outerLLAfter=0;
#endif
}

bool Sequencer::llscDebugTarget(Addr address) const
{
    return m_sePrimitives && m_dataCache_ptr &&
        ((address & 0x7ffffff) == 0x40000 ||
         (address & 0x7ffffff) == 0x40100) && usesOuterAtomic(address);
}

void Sequencer::llscCause(Addr address, const char *event, int success, int status,
    const char *cause, int counted, const char *skipReason)
{
    const Addr line=makeLineAddress(address);
    if (!llscDebugTarget(line)) return;
    auto &d=m_llscDebug[line];
    const std::string ev(event);
    if (ev=="ll_return") { ++d.pair; ++d.ll_returns; d.externalSinceLL=false; }
    if (ev=="cache_invalidate") ++d.cache_invalidations;
    if (ev=="evict") ++d.evictions;
    if (ev=="token_revoke") ++d.token_revokes;
    if (ev=="sc_return" || ev=="sc_local_reject") {
        ++d.sc_seen; d.sc_local_reject += ev=="sc_local_reject";
        d.sc_home_return += ev=="sc_return";
        d.causal_pairs += !m_outerTokenMode && m_sePair.active &&
            m_sePair.invalidated && m_sePair.line==line && success==0;
    }
    int node=-1;
    Addr homePa=0;
#if RUBY_PROTOCOL_CHI
    if(m_haEpBackend) {
        node=m_haEpBackend->nodeId();
        const auto &map=m_haEpBackend->addrMap();
        const int view=map.isDsm(node,line) ? node:map.srcNodeId(line);
        if(view>=0 && view<map.numNodes() && map.isDsm(view,line)) {
            const int home=map.homeNode(view,line);
            homePa=map.buildDsmPA(home,home,map.dsmOffset(line),map.homeSocket(view,line));
        }
    }
#endif
    inform("[LLSC-CAUSE] node=%d socket=%d seq_cpu=%d context=%d generation=%lu line=%#lx "
        "session=%lu ll_req_id=%lu token=%lu token_epoch=%lu turn_generation=%lu pair_id=%lu "
        "event=%s event_seq=%lu tick=%lu mode=%s linked=%d linked_pa=%#lx invalidated=%d "
        "lockflag=%d success=%d status=%d cause=%s counted=%d skip_reason=%s home_pa=%#lx local_pa=%#lx\n",node,m_haSourceSocket,
        m_version,m_debugContext,m_outerGeneration,line,m_outerReservation.session,m_outerReservation.llReqId,
        m_outerReservation.token,m_outerReservation.epoch,m_outerReservation.turnGeneration,d.pair,
        event,++m_llscEventSeq,curTick(),m_outerTokenMode ? "token":"legacy",m_sePair.active,m_sePair.line,
        m_sePair.invalidated,m_debugLockflag,success,status,cause,counted,skipReason,homePa,line);
}

void Sequencer::traceLLSCControl(Addr localPa, Addr homePa, const char *kind,
    uint64_t reqId, int sourceNode, int sourceSocket, bool hadLocalCopy, Tick begin, Tick done)
{
    const Addr line=makeLineAddress(localPa);
    if(!llscDebugTarget(line)) return;
    int node=-1;
#if RUBY_PROTOCOL_CHI
    if(m_haEpBackend) node=m_haEpBackend->nodeId();
#endif
    inform("[LLSC-CONTROL] node=%d socket=%d seq_cpu=%d context=%d generation=%lu line=%#lx "
        "session=%lu ll_req_id=%lu token=%lu token_epoch=%lu turn_generation=%lu "
        "control_kind=%s control_req_id=%lu home_pa=%#lx local_pa=%#lx source_node=%d source_socket=%d "
        "had_local_copy=%d pending_ll=%d matched_pair_id=%lu callback_begin_tick=%lu callback_done_tick=%lu\n",
        node,m_haSourceSocket,m_version,m_debugContext,m_outerGeneration,line,m_outerReservation.session,
        m_outerReservation.llReqId,m_outerReservation.token,m_outerReservation.epoch,m_outerReservation.turnGeneration,
        kind,reqId,homePa,localPa,sourceNode,sourceSocket,hadLocalCopy,m_outerReservePending,
        m_llscDebug[line].pair,begin,done);
}

void Sequencer::llscSummary()
{
    for (const auto &item : m_seEvidence) {
        const auto &e = item.second;
        inform("[SE-LLSC-EVIDENCE] cpu=%d pa=%#lx pairs=%lu invalidated=%lu failed=%lu "
               "final=1 seq_cpu=%d context=%d mode=legacy\n", m_debugContext,
               item.first,e.pairs,e.invalidated,e.failed,m_version,m_debugContext);
    }
    for(const auto &item:m_llscDebug) {
        const auto &d=item.second;
        const auto i=m_seEvidence.find(item.first);
        const SEEvidence e=i==m_seEvidence.end() ? SEEvidence{} : i->second;
        inform("[LLSC-SUMMARY] seq_cpu=%d context=%d socket=%d line=%#lx mode=%s ll_returns=%lu "
            "sc_seen=%lu sc_local_reject=%lu sc_home_return=%lu cache_invalidations=%lu evictions=%lu "
            "token_revokes=%lu owner_releases=%lu ll_cancelled=%lu causal_pairs=%lu pairs=%lu invalidated=%lu failed=%lu\n",
            m_version,m_debugContext,m_haSourceSocket,item.first,m_outerTokenMode ? "token":"legacy",d.ll_returns,
            d.sc_seen,d.sc_local_reject,d.sc_home_return,d.cache_invalidations,d.evictions,d.token_revokes,
            d.owner_releases,d.ll_cancelled,d.causal_pairs,e.pairs,e.invalidated,e.failed);
    }
}

void Sequencer::invalidateSEEvidence(Addr line, const char *kind)
{
    if (m_sePrimitives && !m_outerTokenMode &&
        m_sePair.invalidate(line, m_debugContext, ++m_llscEventSeq))
        llscCause(line, "pair_invalidate", -1, -1, kind);
}

void Sequencer::consumeSEEvidence(Addr line, int context, bool success)
{
    if (!m_sePrimitives || m_outerTokenMode ||
        !m_sePair.matches(line, context)) return;
    const bool invalidated = m_sePair.invalidated &&
        m_sePair.llSeq < m_sePair.invalidationSeq;
    if (!m_sePair.consume(line, context)) return;
    auto &e = m_seEvidence[line];
    ++e.pairs; e.invalidated += invalidated; e.failed += !success;
}

} // namespace ruby
} // namespace gem5
