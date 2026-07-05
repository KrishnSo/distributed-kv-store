#include "kv/TcpClient.h"

#include <cerrno>
#include <cstring>
#include <string>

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

}  // namespace

TcpResponse sendCommand(const std::string& host, int port, const std::string& command, int timeoutMs) {
    addrinfo hints{};
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_family = AF_UNSPEC;

    addrinfo* addresses = nullptr;
    const std::string portText = std::to_string(port);
    const int gai = getaddrinfo(host.c_str(), portText.c_str(), &hints, &addresses);
    if (gai != 0) {
        return {false, "", std::string("getaddrinfo: ") + gai_strerror(gai)};
    }

    int fd = -1;
    std::string error;
    for (const addrinfo* current = addresses; current != nullptr; current = current->ai_next) {
        fd = connectWithTimeout(current, timeoutMs, error);
        if (fd >= 0) {
            break;
        }
    }
    freeaddrinfo(addresses);

    if (fd < 0) {
        return {false, "", error.empty() ? "connect failed" : error};
    }

    const std::string payload = command + "\n";
    if (!writeAllToSocket(fd, payload)) {
        std::string writeError = lastError("send");
        closeSocketQuietly(fd);
        return {false, "", writeError};
    }

    std::optional<std::string> response = readLineFromSocket(fd);
    closeSocketQuietly(fd);
    if (!response.has_value()) {
        return {false, "", "no response"};
    }

    return {true, *response, ""};
}

}  // namespace kv
