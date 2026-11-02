#pragma once

#include <glog/logging.h>

#include <array>
#include <cstddef>
#include <cstring>
#include <functional>
#include <string_view>

namespace star {

class GradusHotKey {
  public:
    static constexpr std::size_t MAX_KEY_BYTES = 32;
    static constexpr std::size_t TABLE_ID_LIMIT = 1ULL << 5;

    std::size_t table_id;
    std::size_t key_size;
    std::array<std::byte, MAX_KEY_BYTES> key_buffer;

    friend struct GradusHotKeyHash;

  public:
    GradusHotKey() : table_id(0), key_size(0), key_buffer{} {}

    GradusHotKey(const void* key, std::size_t key_size, std::size_t table_id) : table_id(table_id), key_size(key_size) {
        CHECK(key_size <= MAX_KEY_BYTES);
        CHECK(table_id < TABLE_ID_LIMIT);
        std::memcpy(this->key_buffer.data(), key, this->key_size);
    }

    bool operator==(const GradusHotKey& other) const {
        return this->table_id == other.table_id && this->key_size == other.key_size
               && std::memcmp(this->key_buffer.data(), other.key_buffer.data(), this->key_size) == 0;
    };

    bool operator!=(const GradusHotKey& other) const { return !(*this == other); }

    bool operator<(const GradusHotKey& other) const {
        if (this->table_id != other.table_id) {
            return this->table_id < other.table_id;
        }
        if (this->key_size != other.key_size) {
            return this->key_size < other.key_size;
        }
        return std::memcmp(this->key_buffer.data(), other.key_buffer.data(), this->key_size) < 0;
    }

    bool operator>(const GradusHotKey& other) const { return other < *this; }
};

struct GradusHotKeyHash {
    static std::size_t hash_combine(std::size_t seed, std::size_t v) {
        return seed ^ (v + 0x9e3779b9 + (seed << 6) + (seed >> 2));
    }
    size_t operator()(const star::GradusHotKey& k) const {
        size_t seed = 0;

        seed = hash_combine(seed, std::hash<std::size_t>{}(k.table_id));

        std::string_view sv(reinterpret_cast<const char*>(k.key_buffer.data()), k.key_size);
        seed = hash_combine(seed, std::hash<std::string_view>{}(sv));

        return seed;
    }
};

} // namespace star

namespace std {
template <> struct hash<star::GradusHotKey> {
    size_t operator()(const star::GradusHotKey& k) const { return star::GradusHotKeyHash{}(k); }
};
} // namespace std
