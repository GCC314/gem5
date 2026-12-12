#ifndef __MEM_RUBY_SYSTEM_SE_REQUEST_CONTRACT_HH__
#define __MEM_RUBY_SYSTEM_SE_REQUEST_CONTRACT_HH__
namespace gem5 { namespace ruby {
inline bool seSCReadGate(bool storeMiss, bool enabled, bool primarySC,
                        bool secondaryST, bool llsc, bool write, bool atomic)
{
    return storeMiss && enabled && primarySC && secondaryST && llsc && write && !atomic;
}
inline bool sePreserveLocalRead(bool sameContext, bool read, bool write,
                               bool llsc, bool atomic, bool inst, bool dsm,
                               bool special)
{
    return sameContext && read && !write && !llsc && !atomic && !inst && !dsm && !special;
}
}}
#endif
