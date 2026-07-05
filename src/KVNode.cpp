#include "kv/KVNode.h"

#include <algorithm>
#include <chrono>
#include <sstream>
#include <thread>

#include "kv/TcpClient.h"

namespace kv {

namespace {

void skipSpaces(const std::string& line, std::size_t& pos) {
    while (pos < line.size() && (line[pos] == ' ' || line[pos] == '\t')) {
        ++pos;
    }
}

bool nextToken(const std::string& line, std::size_t& pos, std::string& token) {
    skipSpaces(line, pos);
    if (pos >= line.size()) {
        return false;
    }

    const std::size_t start = pos;
    while (pos < line.size() && line[pos] != ' ' && line[pos] != '\t') {
        ++pos;
    }
    token = line.substr(start, pos - start);
    return true;
}

std::string remainingText(const std::string& line, std::size_t& pos) {
    skipSpaces(line, pos);
    if (pos >= line.size()) {
        return "";
    }
    return line.substr(pos);
}

bool parseUint64(const std::string& text, uint64_t& value) {
    try {
        std::size_t parsed = 0;
        value = std::stoull(text, &parsed, 10);
        return parsed == text.size();
    } catch (const std::exception&) {
        return false;
    }
}

bool startsWith(const std::string& text, const std::string& prefix) {
    return text.rfind(prefix, 0) == 0;
}

std::string makeLocalPutCommand(const std::string& key, uint64_t version, const std::string& value) {
    return "LOCAL_PUT " + key + " " + std::to_string(version) + " " + value;
}

std::string makeLocalDeleteCommand(const std::string& key, uint64_t version) {
    return "LOCAL_DELETE " + key + " " + std::to_string(version);
}

}  // namespace

KVNode::KVNode(
    NodeInfo self,
    std::vector<NodeInfo> clusterNodes,
    std::size_t replicationFactor,
    std::size_t virtualNodes,
    int heartbeatIntervalMs,
    int peerTimeoutMs)
    : self_(std::move(self)),
      cluster_(std::move(clusterNodes), self_.id, replicationFactor, virtualNodes),
      replicationFactor_(replicationFactor),
      heartbeatIntervalMs_(heartbeatIntervalMs),
      peerTimeoutMs_(peerTimeoutMs) {}

KVNode::~KVNode() {
    stopHeartbeat();
}

std::string KVNode::handleCommand(const std::string& line) {
    std::size_t pos = 0;
    std::string op;
    if (!nextToken(line, pos, op)) {
        return "ERROR empty command";
    }

    if (op == "PING") {
        return "PONG";
    }

    if (op == "CLUSTER") {
        return "OK " + cluster_.describeStatus();
    }

    if (op == "STATS") {
        std::ostringstream out;
        out << "OK live=" << store_.liveSize() << " total=" << store_.totalEntries()
            << " cluster=" << cluster_.describeStatus();
        return out.str();
    }

    std::string key;
    if (!nextToken(line, pos, key)) {
        return "ERROR missing key";
    }

    if (op == "GET") {
        return handleGet(key);
    }

    if (op == "DELETE") {
        return handleDelete(key);
    }

    if (op == "PUT") {
        return handlePut(key, remainingText(line, pos));
    }

    if (op == "LOCAL_GET") {
        return handleLocalGet(key);
    }

    if (op == "LOCAL_PUT") {
        std::string versionText;
        uint64_t version = 0;
        if (!nextToken(line, pos, versionText) || !parseUint64(versionText, version)) {
            return "ERROR missing or invalid version";
        }
        return handleLocalPut(key, version, remainingText(line, pos));
    }

    if (op == "LOCAL_DELETE") {
        std::string versionText;
        uint64_t version = 0;
        if (!nextToken(line, pos, versionText) || !parseUint64(versionText, version)) {
            return "ERROR missing or invalid version";
        }
        return handleLocalDelete(key, version);
    }

    return "ERROR unknown command";
}

void KVNode::startHeartbeat() {
    bool expected = false;
    if (!heartbeatRunning_.compare_exchange_strong(expected, true)) {
        return;
    }
    heartbeatThread_ = std::thread(&KVNode::heartbeatLoop, this);
}

void KVNode::stopHeartbeat() {
    if (!heartbeatRunning_.exchange(false)) {
        return;
    }
    if (heartbeatThread_.joinable()) {
        heartbeatThread_.join();
    }
}

ClusterState& KVNode::clusterState() {
    return cluster_;
}

const ClusterState& KVNode::clusterState() const {
    return cluster_;
}

ShardedKVStore& KVNode::store() {
    return store_;
}

const NodeInfo& KVNode::self() const noexcept {
    return self_;
}

std::string KVNode::handlePut(const std::string& key, const std::string& value) {
    const uint64_t version = nextVersion();
    const std::size_t desiredCopies = desiredReplicaCopies();
    const std::vector<NodeInfo> candidates = cluster_.preferenceListForKey(key, cluster_.nodeCount(), false);

    std::size_t successes = 0;
    for (const NodeInfo& node : candidates) {
        if (successes >= desiredCopies) {
            break;
        }
        if (!shouldTryNode(node)) {
            continue;
        }
        if (applyToNode(node, makeLocalPutCommand(key, version, value))) {
            ++successes;
        }
    }

    if (successes == 0) {
        return "ERROR no replicas reachable";
    }

    return "OK stored copies=" + std::to_string(successes) + " version=" + std::to_string(version);
}

std::string KVNode::handleGet(const std::string& key) {
    const std::vector<NodeInfo> candidates = cluster_.preferenceListForKey(key, cluster_.nodeCount(), false);

    bool reachedAny = false;
    std::optional<StoredValue> best;
    for (const NodeInfo& node : candidates) {
        if (!shouldTryNode(node)) {
            continue;
        }

        ReadResult result = readFromNode(node, key);
        if (!result.reached) {
            continue;
        }
        reachedAny = true;
        if (result.hasEntry && (!best.has_value() || result.entry.version > best->version)) {
            best = result.entry;
        }
    }

    if (!best.has_value()) {
        return reachedAny ? "NOT_FOUND" : "ERROR no replicas reachable";
    }

    repairReplicas(key, *best);
    if (best->deleted) {
        return "NOT_FOUND";
    }
    return "OK " + best->value;
}

std::string KVNode::handleDelete(const std::string& key) {
    const uint64_t version = nextVersion();
    const std::size_t desiredCopies = desiredReplicaCopies();
    const std::vector<NodeInfo> candidates = cluster_.preferenceListForKey(key, cluster_.nodeCount(), false);

    std::size_t successes = 0;
    for (const NodeInfo& node : candidates) {
        if (successes >= desiredCopies) {
            break;
        }
        if (!shouldTryNode(node)) {
            continue;
        }
        if (applyToNode(node, makeLocalDeleteCommand(key, version))) {
            ++successes;
        }
    }

    if (successes == 0) {
        return "ERROR no replicas reachable";
    }

    return "OK deleted copies=" + std::to_string(successes) + " version=" + std::to_string(version);
}

std::string KVNode::handleLocalPut(const std::string& key, uint64_t version, const std::string& value) {
    const bool applied = store_.put(key, value, version);
    return std::string("OK applied=") + (applied ? "1" : "0");
}

std::string KVNode::handleLocalGet(const std::string& key) {
    std::optional<StoredValue> entry = store_.getEntry(key);
    if (!entry.has_value()) {
        return "NOT_FOUND";
    }

    return "OK " + std::to_string(entry->version) + " " + (entry->deleted ? "1" : "0") + " " +
           entry->value;
}

std::string KVNode::handleLocalDelete(const std::string& key, uint64_t version) {
    const bool applied = store_.erase(key, version);
    return std::string("OK applied=") + (applied ? "1" : "0");
}

bool KVNode::applyToNode(const NodeInfo& node, const std::string& command) {
    if (node.id == self_.id) {
        return startsWith(handleCommand(command), "OK");
    }

    TcpResponse response = sendCommand(node.host, node.port, command, peerTimeoutMs_);
    if (!response.networkOk) {
        cluster_.markDead(node.id);
        return false;
    }

    cluster_.markAlive(node.id);
    return startsWith(response.line, "OK");
}

KVNode::ReadResult KVNode::readFromNode(const NodeInfo& node, const std::string& key) {
    std::string responseLine;
    if (node.id == self_.id) {
        responseLine = handleLocalGet(key);
    } else {
        TcpResponse response = sendCommand(node.host, node.port, "LOCAL_GET " + key, peerTimeoutMs_);
        if (!response.networkOk) {
            cluster_.markDead(node.id);
            return {};
        }
        cluster_.markAlive(node.id);
        responseLine = response.line;
    }

    if (responseLine == "NOT_FOUND") {
        return {true, false, {}};
    }

    if (!startsWith(responseLine, "OK")) {
        return {true, false, {}};
    }

    std::size_t pos = 0;
    std::string ok;
    std::string versionText;
    std::string deletedText;
    uint64_t version = 0;
    if (!nextToken(responseLine, pos, ok) || !nextToken(responseLine, pos, versionText) ||
        !nextToken(responseLine, pos, deletedText) || !parseUint64(versionText, version)) {
        return {true, false, {}};
    }

    StoredValue value;
    value.version = version;
    value.deleted = deletedText == "1";
    value.value = remainingText(responseLine, pos);
    return {true, true, value};
}

void KVNode::repairReplicas(const std::string& key, const StoredValue& value) {
    const std::vector<NodeInfo> targets = cluster_.replicaTargetsForKey(key);
    for (const NodeInfo& node : targets) {
        if (value.deleted) {
            applyToNode(node, makeLocalDeleteCommand(key, value.version));
        } else {
            applyToNode(node, makeLocalPutCommand(key, value.version, value.value));
        }
    }
}

bool KVNode::shouldTryNode(const NodeInfo& node) const {
    return node.id == self_.id || cluster_.isAlive(node.id);
}

std::size_t KVNode::desiredReplicaCopies() const {
    return std::max<std::size_t>(1, std::min(replicationFactor_ + 1, cluster_.aliveCount()));
}

uint64_t KVNode::nextVersion() {
    using namespace std::chrono;
    const auto nowMs = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    const uint64_t counter = versionCounter_.fetch_add(1, std::memory_order_relaxed) % 1000000ull;
    return static_cast<uint64_t>(nowMs) * 1000000ull + counter;
}

void KVNode::heartbeatLoop() {
    while (heartbeatRunning_) {
        cluster_.markAlive(self_.id);
        for (const NodeInfo& node : cluster_.nodes()) {
            if (!heartbeatRunning_) {
                break;
            }
            if (node.id == self_.id) {
                continue;
            }
            TcpResponse response = sendCommand(node.host, node.port, "PING", peerTimeoutMs_);
            if (response.networkOk && response.line == "PONG") {
                cluster_.markAlive(node.id);
            } else {
                cluster_.markDead(node.id);
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(heartbeatIntervalMs_));
    }
}

}  // namespace kv
