#include "kv/KVStore.h"

#include <mutex>

#include "kv/Hash.h"

namespace kv {

bool ShardedKVStore::put(const std::string& key, const std::string& value, uint64_t version) {
    Shard& shard = shardFor(key);
    std::unique_lock<std::shared_mutex> lock(shard.mutex);

    auto it = shard.entries.find(key);
    if (it != shard.entries.end() && it->second.version > version) {
        return false;
    }

    shard.entries[key] = StoredValue{version, false, value};
    return true;
}

bool ShardedKVStore::erase(const std::string& key, uint64_t version) {
    Shard& shard = shardFor(key);
    std::unique_lock<std::shared_mutex> lock(shard.mutex);

    auto it = shard.entries.find(key);
    if (it != shard.entries.end() && it->second.version > version) {
        return false;
    }

    shard.entries[key] = StoredValue{version, true, ""};
    return true;
}

std::optional<StoredValue> ShardedKVStore::getEntry(const std::string& key) const {
    const Shard& shard = shardFor(key);
    std::shared_lock<std::shared_mutex> lock(shard.mutex);

    auto it = shard.entries.find(key);
    if (it == shard.entries.end()) {
        return std::nullopt;
    }
    return it->second;
}

std::optional<std::string> ShardedKVStore::get(const std::string& key) const {
    std::optional<StoredValue> entry = getEntry(key);
    if (!entry.has_value() || entry->deleted) {
        return std::nullopt;
    }
    return entry->value;
}

std::size_t ShardedKVStore::liveSize() const {
    std::size_t count = 0;
    for (const Shard& shard : shards_) {
        std::shared_lock<std::shared_mutex> lock(shard.mutex);
        for (const auto& [key, value] : shard.entries) {
            (void)key;
            if (!value.deleted) {
                ++count;
            }
        }
    }
    return count;
}

std::size_t ShardedKVStore::totalEntries() const {
    std::size_t count = 0;
    for (const Shard& shard : shards_) {
        std::shared_lock<std::shared_mutex> lock(shard.mutex);
        count += shard.entries.size();
    }
    return count;
}

ShardedKVStore::Shard& ShardedKVStore::shardFor(const std::string& key) {
    return shards_[fnv1a64(key) % kShardCount];
}

const ShardedKVStore::Shard& ShardedKVStore::shardFor(const std::string& key) const {
    return shards_[fnv1a64(key) % kShardCount];
}

}  // namespace kv
