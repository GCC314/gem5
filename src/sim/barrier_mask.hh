#ifndef __SIM_BARRIER_MASK_HH__
#define __SIM_BARRIER_MASK_HH__
#include <cstdint>

namespace gem5 {
// Bit 31 is a namespace tag, never a participant. Convert only at admission.
inline bool normalizeBarrierMask(uint32_t input, unsigned sockets,
                                 bool nodeEncoding, uint32_t &wire)
{
    const uint32_t tag = input & 0x80000000u;
    const uint32_t participants = input & 0x7fffffffu;
    if (!participants || !sockets || sockets > 2) return false;
    wire = tag;
    if (!nodeEncoding) { wire |= participants; return true; }
    if (participants & ~0xffffu) return false;
    for (unsigned node = 0; node < 16; ++node) {
        if (!(participants & (1u << node))) continue;
        for (unsigned socket = 0; socket < sockets; ++socket) {
            const unsigned plane = node * sockets + socket;
            if (plane >= 31) return false;
            wire |= 1u << plane;
        }
    }
    return true;
}
}
#endif
