#ifndef __MEM_RUBY_SYSTEM_SE_EVIDENCE_PAIR_HH__
#define __MEM_RUBY_SYSTEM_SE_EVIDENCE_PAIR_HH__
#include <cstdint>
namespace gem5 { namespace ruby {
// Observability only. This state must never grant a store permission.
struct SEEvidencePair {
    bool active = false, invalidated = false, consumed = false;
    uint64_t line = 0, pair = 0, llSeq = 0, invalidationSeq = 0;
    int context = -1;
    void begin(uint64_t address, int ctx, uint64_t seq) {
        active = true; invalidated = consumed = false;
        line = address; context = ctx; llSeq = seq; invalidationSeq = 0; ++pair;
    }
    bool matches(uint64_t address, int ctx) const {
        return active && !consumed && line == address && context == ctx;
    }
    bool invalidate(uint64_t address, int ctx, uint64_t seq) {
        if (!matches(address, ctx) || seq <= llSeq || invalidated) return false;
        invalidated = true; invalidationSeq = seq; return true;
    }
    bool consume(uint64_t address, int ctx) {
        if (!matches(address, ctx)) return false;
        consumed = true; active = false; return true;
    }
    void clear() { active = false; }
};
}}
#endif
