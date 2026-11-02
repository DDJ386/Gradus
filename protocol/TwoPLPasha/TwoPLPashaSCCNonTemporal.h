//
// Software Cache-Coherence Manager
//

#pragma once

#include "common/CXLMemory.h"
#include "protocol/Pasha/SCCManager.h"
#include "protocol/TwoPLPasha/TwoPLPashaHelper.h"
#include <cstring>

namespace star {

/*
 * We maintain one bit for each host in each tuple.
 * Bit being 1 means it is safe to read from local cache,
 * otherwise a cacheline flush / non-temporal load is required.
 */
class TwoPLPashaSCCNonTemporal : public SCCManager {
  public:
    void init_scc_metadata(void* scc_meta, std::size_t cur_host_id) override {}

    void do_read(void* scc_meta,
                 std::size_t cur_host_id,
                 void* dst,
                 const void* src,
                 uint64_t size) override {
        memcpy(dst, src, size);
    }

    void do_write(void* scc_meta,
                  std::size_t cur_host_id,
                  void* dst,
                  const void* src,
                  uint64_t size) override {
        memcpy(dst, src, size);
    }

    void
    prepare_read(void* scc_meta, std::size_t cur_host_id, void* scc_data, uint64_t size) override {
        auto* data = static_cast<TwoPLPashaSharedDataSCC*>(scc_data);
        clflush(data, sizeof(TwoPLPashaSharedDataSCC));
        clflush(data->data.get(), size - sizeof(TwoPLPashaSharedDataSCC));
    }

    void
    finish_write(void* scc_meta, std::size_t cur_host_id, void* scc_data, uint64_t size) override {
        auto* data = static_cast<TwoPLPashaSharedDataSCC*>(scc_data);
        clwb(data, sizeof(TwoPLPashaSharedDataSCC));
        clwb(data->data.get(), size - sizeof(TwoPLPashaSharedDataSCC));
    }
};

} // namespace star
