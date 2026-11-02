#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLHot.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLHot.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccHot.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLHot.h"

#include <type_traits>

namespace {

using namespace star;

static_assert(std::is_same_v<GradusHotOccColdOccHotSharedState,
                             GradusHotSharedState<GradusHotOccColdOccHotMetadata>>);
static_assert(std::is_same_v<GradusHotOccColdOccHotRuntime,
                             GradusHotRuntime<GradusHotOccColdOccHotMetadata,
                                              GradusHotOccColdOccMetadataLocal,
                                              GradusHotOccColdOccMetadataRemote>>);
static_assert(std::is_same_v<GradusHotOccColdOccHotRebuildThread,
                             GradusHotRebuildThread<GradusHotOccColdOccHotRuntime>>);

static_assert(std::is_same_v<GradusHotOccCold2PLHotSharedState,
                             GradusHotSharedState<GradusHotOccCold2PLHotMetadata>>);
static_assert(std::is_same_v<GradusHotOccCold2PLHotRuntime,
                             GradusHotRuntime<GradusHotOccCold2PLHotMetadata,
                                              GradusHotOccCold2PLMetadataLocal,
                                              GradusHotOccCold2PLMetadataRemote>>);
static_assert(std::is_same_v<GradusHotOccCold2PLHotRebuildThread,
                             GradusHotRebuildThread<GradusHotOccCold2PLHotRuntime>>);

static_assert(std::is_same_v<GradusHot2PLCold2PLHotSharedState,
                             GradusHotSharedState<GradusHot2PLCold2PLHotMetadata>>);
static_assert(std::is_same_v<GradusHot2PLCold2PLHotRuntime,
                             GradusHotRuntime<GradusHot2PLCold2PLHotMetadata,
                                              GradusHot2PLCold2PLMetadataLocal,
                                              GradusHot2PLCold2PLMetadataRemote>>);
static_assert(std::is_same_v<GradusHot2PLCold2PLHotRebuildThread,
                             GradusHotRebuildThread<GradusHot2PLCold2PLHotRuntime>>);

static_assert(std::is_same_v<GradusHotWaitDie2PLCold2PLHotSharedState,
                             GradusHotSharedState<GradusHotWaitDie2PLCold2PLHotMetadata>>);
static_assert(std::is_same_v<GradusHotWaitDie2PLCold2PLHotRuntime,
                             GradusHotRuntime<GradusHotWaitDie2PLCold2PLHotMetadata,
                                              GradusHotWaitDie2PLCold2PLMetadataLocal,
                                              GradusHotWaitDie2PLCold2PLMetadataRemote>>);
static_assert(std::is_same_v<GradusHotWaitDie2PLCold2PLHotRebuildThread,
                             GradusHotRebuildThread<GradusHotWaitDie2PLCold2PLHotRuntime>>);

} // namespace

int main() { return 0; }
