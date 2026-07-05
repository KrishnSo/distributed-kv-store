#include "kv/TcpClient.h"

#include <cerrno>
#include <cstring>
#include <optional>
#include <string>
#include <unordered_map>

#include <fcntl.h>
#include <netdb.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#include "kv/NetworkUtils.h"

namespace kv {

namespace {

std::string lastError(const std::string& context) {
    return context + ": " + std::strerror(errno);
}

bool waitForConnect(int fd, int timeoutMs) {
    fd_set writeSet;
    FD_ZERO(&writeSet);
    FD_SET(fd, &writeSet);

    timeval timeout{};
    timeout.tv_sec = timeoutMs / 1000;
    timeout.tv_usec = (timeoutMs % 1000) * 1000;

    const int rc = select(fd + 1, nullptr, &writeSet, nullptr, &timeout);
    if (rc <= 0) {
        return false;
    }

    int socketError = 0;
    socklen_t socketErrorSize = sizeof(socketError);
    if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &socketError, &socketErrorSize) != 0) {
        return false;
    }

    if (socketError != 0) {
        errno = socketError;
        return false;
    }
    return true;
}

int connectWithTimeout(const addrinfo* address, int timeoutMs, std::string& error) {
    int fd = socket(address->ai_family, address->ai_socktype, address->ai_protocol);
    if (fd < 0) {
        error = lastError("socket");
        return -1;
    }

    setSocketTimeouts(fd, timeoutMs);

    const int oldFlags = fcntl(fd, F_GETFL, 0);
    if (oldFlags >= 0) {
        fcntl(fd, F_SETFL, oldFlags | O_NONBLOCK);
    }

    const int rc = connect(fd, address->ai_addr, address->ai_addrlen);
    if (rc == 0 || (rc < 0 && errno == EINPROGRESS && waitForConnect(fd, timeoutMs))) {
        if (oldFlags >= 0) {
            fcntl(fd, F_SETFL, oldFlags);
        }
        return fd;
    }

    error = lastError("connect");
    closeSocketQuietly(fd);
    return -1;
}

int connectToHost(const std::string& host, int port, int timeoutMs, std::string& error) {
    addrinfo hints{};
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_family = AF_UNSPEC;

    addrinfo* addresses = nullptr;
    const std::string portText = std::to_string(port);
    const int gai = getaddrinfo(host.c_str(), portText.c_str(), &hints, &addresses);
    if (gai != 0) {
        error = std::string("getaddrinfo: ") + gai_strerror(gai);
        return -1;
    }

    int fd = -1;
    for (const addrinfo* current = addresses; current != nullptr; current = current->ai_next) {
        fd = connectWithTimeout(current, timeoutMs, error);
        if (fd >= 0) {
            break;
        }
    }
    freeaddrinfo(addresses);
    return fd;
}

bool exchangeOnSocket(int fd, const std::string& command, std::string& responseLine, std::string& error) {
    const std::string payload = command + "\n";
    if (!writeAllToSocket(fd, payload)) {
        error = lastError("send");
        return false;
    }

    std::optional<std::string> response = readLineFromSocket(fd);
    if (!response.has_value()) {
        error = "no response";
        return false;
    }

    responseLine = *response;
    return true;
}

struct ConnectionCache {
    ~ConnectionCache() {
        for (auto& [key, fd] : fds) {
            (void)key;
            closeSocketQuietly(fd);
        }
    }

    std::unordered_map<std::string, int> fds;
};

}  // namespace

TcpResponse sendCommand(const std::string& host, int port, const std::string& command, int timeoutMs) {
    static thread_local ConnectionCache cache;
    const std::string cacheKey = host + ":" + std::to_string(port);
    std::string error;

    for (int attempt = 0; attempt < 2; ++attempt) {
        auto it = cache.fds.find(cacheKey);
        if (it == cache.fds.end()) {
            int fd = connectToHost(host, port, timeoutMs, error);
            if (fd < 0) {
                return {false, "", error.empty() ? "connect failed" : error};
            }
            it = cache.fds.emplace(cacheKey, fd).first;
        }

        std::string responseLine;
        if (exchangeOnSocket(it->second, command, responseLine, error)) {
            return {true, responseLine, ""};
        }

        closeSocketQuietly(it->second);
        cache.fds.erase(it);
    }

    return {false, "", error.empty() ? "request failed" : error};
}

}  // namespace kv
