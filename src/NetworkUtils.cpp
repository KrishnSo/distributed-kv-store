#include "kv/NetworkUtils.h"

#include <cerrno>
#include <cstring>

#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

namespace kv {

std::optional<std::string> readLineFromSocket(int fd, std::size_t maxBytes) {
    std::string line;
    line.reserve(128);

    while (line.size() < maxBytes) {
        char ch = '\0';
        const ssize_t n = recv(fd, &ch, 1, 0);
        if (n == 1) {
            if (ch == '\n') {
                return line;
            }
            if (ch != '\r') {
                line.push_back(ch);
            }
            continue;
        }

        if (n == 0) {
            if (!line.empty()) {
                return line;
            }
            return std::nullopt;
        }

        if (errno == EINTR) {
            continue;
        }

        return std::nullopt;
    }

    return std::nullopt;
}

bool writeAllToSocket(int fd, std::string_view data) {
    std::size_t written = 0;
    while (written < data.size()) {
        int flags = 0;
#ifdef MSG_NOSIGNAL
        flags |= MSG_NOSIGNAL;
#endif
        const ssize_t n = send(fd, data.data() + written, data.size() - written, flags);
        if (n > 0) {
            written += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

void setSocketTimeouts(int fd, int timeoutMs) {
    if (timeoutMs <= 0) {
        return;
    }

    timeval timeout{};
    timeout.tv_sec = timeoutMs / 1000;
    timeout.tv_usec = (timeoutMs % 1000) * 1000;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

#ifdef SO_NOSIGPIPE
    int enabled = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &enabled, sizeof(enabled));
#endif
}

void closeSocketQuietly(int fd) {
    if (fd >= 0) {
        close(fd);
    }
}

}  // namespace kv
