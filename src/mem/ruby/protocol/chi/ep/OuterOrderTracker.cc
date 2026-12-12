#include "mem/ruby/protocol/chi/ep/OuterOrderTracker.hh"
// State transitions are shared inline with the standalone reference histories.
static_assert(sizeof(cc::order::Stream) == 24, "outer stream identity layout");
