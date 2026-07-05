#pragma once

#include <string>

namespace kv {

struct TcpResponse {
    bool networkOk = false;
    std::string line;
    std::string error;
};

TcpResponse sendCommand(
    const std::string& host,
    int port,
    const std::string& command,
    int timeoutMs = 500);

}  // namespace kv
