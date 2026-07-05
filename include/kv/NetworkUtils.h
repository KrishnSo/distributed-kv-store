#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

namespace kv {

std::optional<std::string> readLineFromSocket(int fd, std::size_t maxBytes = 1024 * 1024);
bool writeAllToSocket(int fd, std::string_view data);
void setSocketTimeouts(int fd, int timeoutMs);
void closeSocketQuietly(int fd);

}  // namespace kv
