#pragma once
#include <cstdint>

// Offline OSD payload features. The original vectors predate CRUSH_V2
// admission. The request-only v8 suite also omits HASHPSPOOL.
namespace native_policy {
// Bits 1, 2, 4, 5, 8, 9, 15, 23, 28, 42, 57, 59, 61
constexpr std::uint64_t OSDFeatures = 0x2a00040010808336ULL;
// Bits 1, 2, 4, 5, 8, 9, 15, 21, 23, 28, 42, 56, 57, 59, 61
constexpr std::uint64_t replicatedPGV8Features = 0x2b00040010a08336ULL;
// Bits 1, 2, 4, 5, 8, 9, 15, 21, 23, 28, 30, 42, 56, 57, 58, 59, 61
constexpr std::uint64_t replicatedPGReplyV8Features = 0x2f00040050a08336ULL;
// Bits 1, 2, 4, 5, 8, 9, 15, 21, 23, 28, 30, 42, 49, 56, 57, 58, 59, 61
constexpr std::uint64_t replicatedPGRequestV9Features = 0x2f02040050a08336ULL;
}
