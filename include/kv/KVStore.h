#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>

namespace kv {

struct StoredValue {
    uint64_t version = 0;
    bool deleted = false;
    std::string value;
};

class ShardedKVStore {
public:
    bool put(const std::string& key, const std::string& value, uint64_t version);
    bool erase(const std::string& key, uint64_t version);

    std::optional<StoredValue> getEntry(const std::string& key) const;
    std::optional<std::string> get(const std::string& key) const;

    std::size_t liveSize() const;
    std::size_t totalEntries() const;

private:
    static constexpr std::size_t kShardCount = 64;

    struct Shard {
        mutable std::shared_mutex mutex;
        std::unordered_map<std::string, StoredValue> entries;
    };

    Shard& shardFor(const std::string& key);
    const Shard& shardFor(const std::string& key) const;

    std::array<Shard, kShardCount> shards_;
};

}  // namespace kv
