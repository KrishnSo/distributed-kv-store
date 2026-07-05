#include "kv/Hash.h"

namespace kv {

uint64_t fnv1a64(std::string_view input) {
    constexpr uint64_t offsetBasis = 14695981039346656037ull;
    constexpr uint64_t prime = 1099511628211ull;

    uint64_t hash = offsetBasis;
    for (unsigned char ch : input) {
        hash ^= ch;
        hash *= prime;
    }
    return hash;
}

}  // namespace kv
