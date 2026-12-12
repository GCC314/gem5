/*
 * Copyright (c) 2019-2021 ARM Limited
 * All rights reserved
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

#ifndef __MEM_RUBY_SYSTEM_SEQUENCER_HH__
#define __MEM_RUBY_SYSTEM_SEQUENCER_HH__

#include <iostream>
#include <functional>
#include <list>
#include <map>
#include <unordered_map>
#include <set>

#include "cpu/testers/rubytest/RubyTester.hh"
#include "mem/ruby/common/Address.hh"
#include "mem/ruby/protocol/MachineType.hh"
#include "mem/ruby/protocol/RubyRequestType.hh"
#include "mem/ruby/protocol/SequencerRequestType.hh"
#include "mem/ruby/structures/CacheMemory.hh"
#include "mem/ruby/system/RubyPort.hh"
#include "params/RubySequencer.hh"
#include "mem/ruby/system/SEEvidencePair.hh"
#include "mem/ruby/system/LocalReservation.hh"

namespace gem5
{

namespace ruby
{

class EPBackend;

struct SequencerRequest
{
    PacketPtr pkt;
    RubyRequestType m_type;
    RubyRequestType m_second_type;
    Cycles issue_time;
    SequencerRequest(PacketPtr _pkt, RubyRequestType _m_type,
                     RubyRequestType _m_second_type, Cycles _issue_time)
                : pkt(_pkt), m_type(_m_type), m_second_type(_m_second_type),
                  issue_time(_issue_time)
    {}

    bool functionalWrite(Packet *func_pkt) const
    {
        // Follow-up on RubyRequest::functionalWrite
        // This makes sure the hitCallback won't overrite the value we
        // expect to find
        assert(func_pkt->isWrite());
        return func_pkt->trySatisfyFunctional(pkt);
    }
};

class Sequencer : public RubyPort
{
  public:
    CacheMemory *getDataCache() const { return m_dataCache_ptr; }
    typedef RubySequencerParams Params;
    Sequencer(const Params &);
    ~Sequencer();

    /**
     * Proxy function to writeCallback that first
     * invalidates the line address in the local monitor.
     */
    void writeCallbackScFail(Addr address,
                        DataBlock& data);

    // Public Methods
    virtual void wakeup(); // Used only for deadlock detection
    void resetStats() override;
    DrainState drain() override;
    void drainResume() override;
    void collateStats();

    void writeCallback(Addr address,
                       DataBlock& data,
                       const bool externalHit = false,
                       const MachineType mach = MachineType_NUM,
                       const Cycles initialRequestTime = Cycles(0),
                       const Cycles forwardRequestTime = Cycles(0),
                       const Cycles firstResponseTime = Cycles(0),
                       const bool noCoales = false);

    // Write callback that prevents coalescing
    void writeUniqueCallback(Addr address, DataBlock& data)
    {
        writeCallback(address, data, true, MachineType_NUM, Cycles(0),
                      Cycles(0), Cycles(0), true);
    }

    void readCallback(Addr address,
                      DataBlock& data,
                      const bool externalHit = false,
                      const MachineType mach = MachineType_NUM,
                      const Cycles initialRequestTime = Cycles(0),
                      const Cycles forwardRequestTime = Cycles(0),
                      const Cycles firstResponseTime = Cycles(0));

    void atomicCallback(Addr address,
                        DataBlock& data,
                        const bool externalHit = false,
                        const MachineType mach = MachineType_NUM,
                        const Cycles initialRequestTime = Cycles(0),
                        const Cycles forwardRequestTime = Cycles(0),
                        const Cycles firstResponseTime = Cycles(0));

    void unaddressedCallback(Addr unaddressedReqId,
                             RubyRequestType requestType,
                             const MachineType mach = MachineType_NUM,
                             const Cycles initialRequestTime = Cycles(0),
                             const Cycles forwardRequestTime = Cycles(0),
                             const Cycles firstResponseTime = Cycles(0));

    void completeHitCallback(std::vector<PacketPtr>& list);
    void invL1Callback();
    void invL1();

    RequestStatus makeRequest(PacketPtr pkt) override;
    void revokeOuterReservation(Addr line, uint64_t token, uint64_t epoch);
    bool usesOuterAtomic(Addr address) const;
    static void clearOuterMonitorContext(int context, const char *origin = "lockflag_clear",
        Addr pc = 0, Addr requestPa = 0, const char *cmd = "LOCKFLAG",
        int oldLockflag = -1, int newLockflag = 0);
    /** Called by real ThreadContext lifecycle entries, even without a request. */
    static void contextLifecycle(int context, const char *origin);
    static void squashOuterOrder(const RequestPtr &request, bool pendingResponse);
    static bool armPhase1PendingLl(int context, uint64_t round, int cpu);
    static bool releasePhase1PendingLl(int context);
    static bool monitorGenerationCurrent(const RequestPtr &request);
    static void phase1SetControl(int context, unsigned operation,
                                 uint64_t round, uint64_t argument);
    static bool phase1DrainArrive(uint32_t mask, uint32_t seq);
    static void phase1ContextMigrated(int context, int old_cpu, int new_cpu,
                                     unsigned old_socket, unsigned new_socket);
    static void phase1DrainClosed(int context);
    static void outerFenceRetired(const RequestPtr &request, int context);
    void setOuterOrderCpu(int cpu);
    size_t exitResponsibilities() const;
    static void recordFailedExclusive(int context, Addr address,
        int lockflag = -1, Addr linkedPa = 0, Addr pc = 0);
    static void observeLLSCLockflag(int context, int value);
    bool atomicMonitorMatches(uint32_t cpu,uint32_t context,uint64_t generation) const;
    void releaseOuterMonitor(unsigned reason, const char *origin = "lockflag_clear",
        PacketPtr pkt = nullptr, Addr pc = 0, Addr requestPa = 0,
        const char *cmd = "none", int oldLockflag = -1, int newLockflag = -1);
    void traceLLSCControl(Addr localPa, Addr homePa, const char *kind,
        uint64_t reqId, int sourceNode, int sourceSocket, bool hadLocalCopy,
        Tick begin, Tick done);
    virtual bool empty() const;
    int outstandingCount() const override;
    bool bypassBackingStore(Addr address) const override;

    bool isDeadlockEventScheduled() const override
    { return deadlockCheckEvent.scheduled(); }

    void descheduleDeadlockEvent() override
    { deschedule(deadlockCheckEvent); }

    virtual void print(std::ostream& out) const;

    void markRemoved();
    void evictionCallback(Addr address);
    int coreId() const { return m_coreId; }

    // CHI HA permission facade. Return 0 outside the HA DSM path, 1 while the
    // asynchronous transaction is pending, and 2 after a validated grant.
    bool needsHAPermission(Addr address) const;
    bool haDirectStoreMissEnabled() const;
    bool isStoreConditional(Addr address) const;
    bool haStoreConditionalCommitReady(Addr address);
    void completeHAStoreConditionalMiss(Addr address, DataBlock& data);
    int requestHAReadPermission(Addr address, DataBlock& data,
                                bool storeMiss = false);
    int requestHAStorePermission(Addr address, DataBlock& data, bool dataValid);
    void completeHAStore(Addr address, DataBlock& data, bool externalHit);
    // True iff the last HA store grant was permission-only (UseLocal): the
    // requester owns the singleton latest line and must keep its local value.
    bool haStoreGrantUseLocal(Addr address) const;
    void notifyEndpointPublication(Addr address);
    void notifyOuterAccessPublished(uint64_t seq, uint32_t cpu,
                                   uint32_t context, uint64_t generation);

    virtual int functionalWrite(Packet *func_pkt) override;

    void recordRequestType(SequencerRequestType requestType);
    statistics::Histogram& getOutstandReqHist() { return m_outstandReqHist; }

    statistics::Histogram& getLatencyHist() { return m_latencyHist; }
    statistics::Histogram& getTypeLatencyHist(uint32_t t)
    { return *m_typeLatencyHist[t]; }

    statistics::Histogram& getHitLatencyHist() { return m_hitLatencyHist; }
    statistics::Histogram& getHitTypeLatencyHist(uint32_t t)
    { return *m_hitTypeLatencyHist[t]; }

    statistics::Histogram& getHitMachLatencyHist(uint32_t t)
    { return *m_hitMachLatencyHist[t]; }

    statistics::Histogram& getHitTypeMachLatencyHist(uint32_t r, uint32_t t)
    { return *m_hitTypeMachLatencyHist[r][t]; }

    statistics::Histogram& getMissLatencyHist()
    { return m_missLatencyHist; }
    statistics::Histogram& getMissTypeLatencyHist(uint32_t t)
    { return *m_missTypeLatencyHist[t]; }

    statistics::Histogram& getMissMachLatencyHist(uint32_t t) const
    { return *m_missMachLatencyHist[t]; }

    statistics::Histogram&
    getMissTypeMachLatencyHist(uint32_t r, uint32_t t) const
    { return *m_missTypeMachLatencyHist[r][t]; }

    statistics::Histogram& getIssueToInitialDelayHist(uint32_t t) const
    { return *m_IssueToInitialDelayHist[t]; }

    statistics::Histogram&
    getInitialToForwardDelayHist(const MachineType t) const
    { return *m_InitialToForwardDelayHist[t]; }

    statistics::Histogram&
    getForwardRequestToFirstResponseHist(const MachineType t) const
    { return *m_ForwardToFirstResponseDelayHist[t]; }

    statistics::Histogram&
    getFirstResponseToCompletionDelayHist(const MachineType t) const
    { return *m_FirstResponseToCompletionDelayHist[t]; }

    statistics::Counter getIncompleteTimes(const MachineType t) const
    { return m_IncompleteTimes[t]; }

  protected:
    void issueRequest(PacketPtr pkt, RubyRequestType type);
    virtual void hitCallback(SequencerRequest* srequest, DataBlock& data,
                             bool llscSuccess,
                             const MachineType mach, const bool externalHit,
                             const Cycles initialRequestTime,
                             const Cycles forwardRequestTime,
                             const Cycles firstResponseTime,
                             const bool was_coalesced);

    virtual bool processReadCallback(SequencerRequest &seq_req,
                                     DataBlock& data,
                                     const bool rubyRequest,
                                     bool externalHit,
                                     const MachineType mach,
                                     Cycles initialRequestTime,
                                     Cycles forwardRequestTime,
                                     Cycles firstResponseTime);

    void recordMissLatency(SequencerRequest* srequest, bool llscSuccess,
                           const MachineType respondingMach,
                           bool isExternalHit, Cycles initialRequestTime,
                           Cycles forwardRequestTime,
                           Cycles firstResponseTime);

  private:
    // Private copy constructor and assignment operator
    Sequencer(const Sequencer& obj);
    Sequencer& operator=(const Sequencer& obj);

  protected:
    // RequestTable contains both read and write requests, handles aliasing
    std::unordered_map<Addr, std::list<SequencerRequest>> m_RequestTable;
    // UnadressedRequestTable contains "unaddressed" requests,
    // guaranteed not to alias each other
    std::unordered_map<uint64_t, SequencerRequest> m_UnaddressedRequestTable;

    Cycles m_deadlock_threshold;

    virtual RequestStatus insertRequest(PacketPtr pkt,
                                        RubyRequestType primary_type,
                                        RubyRequestType secondary_type);

    RubySystem *m_ruby_system;

  private:
    int m_max_outstanding_requests;

    int m_num_pending_invs;

    PacketPtr m_cache_inv_pkt;

    CacheMemory* m_dataCache_ptr;
    // Opt-in SE primitive work; legacy paths retain their original behaviour.
    bool m_sePrimitives = false;
    bool m_outerTokenMode = false;
    size_t m_outerPending = 0;
    bool m_outerReservePending = false;
    uint64_t m_outerInvocation = 0;
    uint64_t m_outerGeneration = 1;
    int m_outerContext = -1;
    int m_orderPhysicalCpu = -1;
    unsigned m_outerFailures = 0;
    Tick m_outerLLAfter = 0;
    EventFunctionWrapper m_outerRetryEvent;
    bool m_outerCancelled = false;
    size_t m_outerReleasesPending = 0;
    bool m_phase1LlArmed = false, m_phase1LlRelease = false;
    uint64_t m_phase1LlRound = 0;
    int m_phase1LlCpu = -1;
    struct Phase1Control {
        unsigned operation = 0;
        uint64_t round = 0, argument = 0;
        uint64_t llK = 0, generation = 0;
        uint64_t token = 0, epoch = 0, oldValue = 0, newValue = 0;
        uint64_t llInvoked = 0;
        Addr line = 0;
        bool active = false, cleared = false, oldScReturned = false;
        bool fresh = false;
        bool clearReported = false;
        bool releaseTraced = false, returnTraced = false;
        bool drainStarted = false, drainClosed = false, resumed = false;
        int resumeCpu = -1;
        int issueCpu = -1, issueSocket = -1;
    } m_phase1Control;
    static std::map<int, Phase1Control> phase1Controls;
    void traceMonitor(const char *phase, Addr line = 0, int success = -1,
                      bool installed = false, uint64_t token = 0,
                      uint64_t epoch = 0);
    void tracePhase1LlIssue(PacketPtr pkt);
    void tracePhase1LlReturn(PacketPtr pkt, bool installed,
                            uint64_t token = 0, uint64_t epoch = 0);
    void tracePhase1ScReturn(PacketPtr pkt, bool success);
    void printOrderCpuState(bool final) const;
    std::function<void()> m_phase1LlHeld;
    bool m_phase1HeldTokenKnown = false;
    uint64_t m_phase1HeldToken = 0, m_phase1HeldEpoch = 0;
    bool deferPhase1Ll(PacketPtr pkt, std::function<void()> completion);
    Addr m_outerPendingLLLine = 0;
    uint64_t m_outerPendingLLGeneration = 0;
    uint32_t m_outerPendingLLContext = 0;
    static std::set<Sequencer *> outerSequencers;
    std::set<Addr> m_outerLines;
    struct OuterReservation {
        Addr line = 0;
        uint64_t token = 0, epoch = 0;
        bool valid = false;
        uint64_t session=0, llReqId=0, turnGeneration=0;
        uint64_t generation=0;
        uint32_t context=0;
    } m_outerReservation;
    std::set<std::pair<uint64_t,uint64_t>> m_outerRevokeTombstones;
    bool m_outerOrder = false;
    bool m_orderWideISH = false;
    uint64_t m_orderSession = 0;
    // Retain old generations only until their actual EP children terminate.
    std::map<std::pair<uint32_t, uint64_t>, uint64_t> m_orderStreams;
    std::map<std::pair<uint32_t, uint64_t>, uint64_t> m_orderFenceIds;
    struct OrderFenceState {
        uint64_t id = 0, cut = 0, generation = 0;
        uint32_t context = 0;
        bool outerDone = false, tlbiDone = true;
    };
    std::map<PacketPtr, OrderFenceState> m_orderFences;
    EventFunctionWrapper m_orderWakeEvent;
    bool prepareOuterAccess(PacketPtr pkt);
    void completeOuterAccess(PacketPtr pkt);
    RequestStatus makeOuterFence(PacketPtr pkt);
    void orderWakeup();
    void scheduleOrderWakeup();
    bool orderDrained() const;
    void advanceContextGeneration(const char *origin);
    // Causal evidence: only a coherence clear after this LL counts.
    SEEvidencePair m_sePair;
    LocalReservation m_localReservation;
    void consumeSEEvidence(Addr line, int context, bool success);
    void invalidateSEEvidence(Addr line, const char *kind);
    struct SEEvidence {
        uint64_t pairs = 0;
        uint64_t invalidated = 0;
        uint64_t failed = 0;
    };
    std::unordered_map<Addr, SEEvidence> m_seEvidence;
    // Diagnostic-only counters: never used for protocol decisions or verification.
    struct LLSCDebug {
        uint64_t pair = 0, ll_returns = 0, sc_seen = 0, sc_local_reject = 0;
        uint64_t sc_home_return = 0, cache_invalidations = 0, evictions = 0;
        uint64_t token_revokes = 0, owner_releases = 0, ll_cancelled = 0;
        uint64_t causal_pairs = 0;
        bool externalSinceLL = false;
    };
    std::unordered_map<Addr, LLSCDebug> m_llscDebug;
    uint64_t m_llscEventSeq = 0;
    int m_debugContext = -1, m_debugLockflag = -1;
    bool llscDebugTarget(Addr address) const;
    void llscCause(Addr address, const char *event, int success = -1,
        int status = -1, const char *cause = "none", int counted = -1,
        const char *skipReason = "none");
    void llscSummary();

    // The cache access latency for top-level caches (L0/L1). These are
    // currently assessed at the beginning of each memory access through the
    // sequencer.
    // TODO: Migrate these latencies into top-level cache controllers.
    Cycles m_data_cache_hit_latency;
    Cycles m_inst_cache_hit_latency;

    // Global outstanding request count, across all request tables
    int m_outstanding_count;
    bool m_deadlock_check_scheduled;

    int m_coreId;

    uint64_t m_unaddressedTransactionCnt;

    bool m_runningGarnetStandalone;

    EPBackend *m_haEpBackend = nullptr;
    int m_haSourceSocket = 0;
    struct HAPermissionState
    {
        uint64_t reqId = 0;
        uint64_t epoch = 0;
        uint64_t homePa = 0;
        int homeNode = -1;
        int homeSocket = 0;
        bool isWrite = false;
        bool granted = false;
        // Home granted permission without data: the requester holds the
        // singleton latest line and must keep its local value.
        bool useLocal = false;
        bool fullLineValid = false;
        bool storePreimageValid = false;
        uint64_t storePrevious = 0;
        uint64_t storeGuard = 0;
        uint64_t byteMask = 0;
        DataBlock writeData{64};
    };
    std::unordered_map<Addr, HAPermissionState> m_haPermissions;

    //! Histogram for number of outstanding requests per cycle.
    statistics::Histogram m_outstandReqHist;

    //! Histogram for holding latency profile of all requests.
    statistics::Histogram m_latencyHist;
    std::vector<statistics::Histogram *> m_typeLatencyHist;

    //! Histogram for holding latency profile of all requests that
    //! hit in the controller connected to this sequencer.
    statistics::Histogram m_hitLatencyHist;
    std::vector<statistics::Histogram *> m_hitTypeLatencyHist;

    //! Histograms for profiling the latencies for requests that
    //! did not required external messages.
    std::vector<statistics::Histogram *> m_hitMachLatencyHist;
    std::vector<std::vector<statistics::Histogram *>> m_hitTypeMachLatencyHist;

    //! Histogram for holding latency profile of all requests that
    //! miss in the controller connected to this sequencer.
    statistics::Histogram m_missLatencyHist;
    std::vector<statistics::Histogram *> m_missTypeLatencyHist;

    //! Histograms for profiling the latencies for requests that
    //! required external messages.
    std::vector<statistics::Histogram *> m_missMachLatencyHist;
    std::vector<std::vector<statistics::Histogram *>>
        m_missTypeMachLatencyHist;

    //! Histograms for recording the breakdown of miss latency
    std::vector<statistics::Histogram *> m_IssueToInitialDelayHist;
    std::vector<statistics::Histogram *> m_InitialToForwardDelayHist;
    std::vector<statistics::Histogram *> m_ForwardToFirstResponseDelayHist;
    std::vector<statistics::Histogram *> m_FirstResponseToCompletionDelayHist;
    std::vector<statistics::Counter> m_IncompleteTimes;

    EventFunctionWrapper deadlockCheckEvent;

    // support for LL/SC

    /**
     * Places the cache line address into the global monitor
     * tagged with this Sequencer object's version id.
     */
    void llscLoadLinked(const Addr, ContextID);

    /**
     * Removes the cache line address from the global monitor.
     * This is independent of this Sequencer object's version id.
     */
    void llscClearMonitor(const Addr);

    /**
     * Searches for cache line address in the global monitor
     * tagged with this Sequencer object's version id.
     * If a match is found, the entry is is erased from
     * the global monitor.
     *
     * @return a boolean indicating if the line address was found.
     */
    bool llscStoreConditional(const Addr, ContextID);


    /**
     * Increment the unaddressed transaction counter
     */
    void incrementUnaddressedTransactionCnt();

    /**
     * Generate the current unaddressed transaction ID based on the counter
     * and the Sequencer object's version id.
     */
    uint64_t getCurrentUnaddressedTransactionID() const;

  public:
    /**
     * Searches for cache line address in the global monitor
     * tagged with this Sequencer object's version id.
     *
     * @return a boolean indicating if the line address was found.
     */
    bool llscCheckMonitor(const Addr);
    void llscSyncCacheMonitor(Addr address);


    /**
     * Removes all addresses from the local monitor.
     * This is independent of this Sequencer object's version id.
     */
    void llscClearLocalMonitor(const char *origin = "lockflag_clear");
    void seInvalidateReservation(Addr address);
};

inline std::ostream&
operator<<(std::ostream& out, const Sequencer& obj)
{
    obj.print(out);
    out << std::flush;
    return out;
}

} // namespace ruby
} // namespace gem5

#endif // __MEM_RUBY_SYSTEM_SEQUENCER_HH__
