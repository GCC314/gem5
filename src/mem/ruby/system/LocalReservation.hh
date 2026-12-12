#ifndef __MEM_RUBY_SYSTEM_LOCAL_RESERVATION_HH__
#define __MEM_RUBY_SYSTEM_LOCAL_RESERVATION_HH__
#include <cstdint>

namespace gem5 { namespace ruby {
// Architectural state, deliberately independent of cache allocation and of the
// diagnostic SEEvidencePair (which survives invalidation until a failed SC).
struct LocalReservation {
    uint64_t line = 0, generation = 0, identity = 0;
    int context = -1;
    bool valid = false;
    void establish(uint64_t l, int c, uint64_t g, uint64_t id) {
        line=l; context=c; generation=g; identity=id; valid=true;
    }
    bool matches(uint64_t l, int c, uint64_t g) const {
        return valid && line==l && context==c && generation==g;
    }
    void invalidate(uint64_t l) { if (line==l) valid=false; }
    void clear() { valid=false; }
};
} }
#endif
