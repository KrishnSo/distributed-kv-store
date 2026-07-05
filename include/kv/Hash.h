#pragma once

#include <cstdint>
#include <string_view>

namespace kv {

uint64_t fnv1a64(std::string_view input);

}  // namespace kv
