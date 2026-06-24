#include "core/factory/WorkerFactory.h"

#include <glog/logging.h>

int main() {
    CHECK(star::WorkerFactory::is_supported_protocol("Gradus"));
    CHECK(star::WorkerFactory::is_supported_protocol("hot_occ-cold-occ"));
    CHECK(star::WorkerFactory::is_supported_protocol("hot_occ-cold_2pl"));
    CHECK(star::WorkerFactory::is_supported_protocol("hot_2pl-cold_2pl"));
    CHECK(star::WorkerFactory::is_supported_protocol("hot_2pl-cold_occ"));
    CHECK(!star::WorkerFactory::is_supported_protocol("hot_occ-cold_something"));
    return 0;
}
