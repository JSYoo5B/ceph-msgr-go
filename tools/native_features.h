#pragma once
#include <cstdint>

// Offline OSD payload features. The original vectors predate CRUSH_V2
// admission. OSDFeatures and offlineMonFeatures denote handshakeFeatures
// without bit 36. The replicatedPG names are full masks including the Go
// policy deltas of the same name. The request-only v8 suite also omits HASHPSPOOL.
namespace native_policy {
// Bits 1, 2, 4, 5, 8, 9, 15, 23, 28, 42, 57, 59, 61
constexpr std::uint64_t OSDFeatures = 0x2a00040010808336ULL;
// Bits 1, 2, 4, 5, 8, 9, 15, 21, 23, 28, 42, 56, 57, 59, 61
constexpr std::uint64_t replicatedPGV8Features = 0x2b00040010a08336ULL;
// Bits 1, 2, 4, 5, 8, 9, 15, 21, 23, 28, 30, 42, 56, 57, 58, 59, 61
constexpr std::uint64_t replicatedPGReplyV8Features = 0x2f00040050a08336ULL;
// Bits 1, 2, 4, 5, 8, 9, 15, 21, 23, 28, 30, 42, 49, 56, 57, 58, 59, 61
constexpr std::uint64_t replicatedPGRequestV9Features = 0x2f02040050a08336ULL;
// Bits 0, 1, 2, 4, 5, 9, 15, 16, 18, 23, 25, 28, 29, 30, 36, 41, 42, 48, 57, 58, 59, 61
constexpr std::uint64_t MDSMonFeatures = 0x2e01061072858237ULL;
// Bits 1, 2, 4, 5, 8, 9, 12, 15, 23, 28, 42, 57, 59, 61
constexpr std::uint64_t MDSOSDFeatures = 0x2a00040010809336ULL;
// Bits 0, 1, 2, 4, 5, 9, 15, 23, 28, 29, 42, 57, 59, 61
constexpr std::uint64_t MDSPeerFeatures = 0x2a00040030808237ULL;
// Bits 0, 1, 2, 4, 5, 9, 13, 15, 21, 23, 28, 42, 57, 59, 61
constexpr std::uint64_t MgrOSDPeerFeatures = 0x2a00040010a0a237ULL;
// Bits 21, 59
constexpr std::uint64_t MgrOSDPeerRequiredFeatures = 0x0800000000200000ULL;
// Bits 1, 2, 4, 5, 9, 11, 12, 13, 15, 23, 28, 29, 42, 57, 59, 61
constexpr std::uint64_t MonClientPeerFeatures = 0x2a0004003080ba36ULL;
// Bits 0, 1, 2, 4, 5, 9, 11, 13, 15, 23, 28, 29, 42, 57, 59, 61
constexpr std::uint64_t MonMDSPeerFeatures = 0x2a0004003080aa37ULL;
// Bits 1, 2, 4, 5, 9, 11, 13, 15, 23, 28, 42, 57, 59, 61
constexpr std::uint64_t MonMgrPeerFeatures = 0x2a0004001080aa36ULL;
// Bits 0, 1, 2, 4, 5, 9, 11, 13, 15, 18, 23, 25, 28, 36, 41, 42, 48, 57, 58, 59, 61
constexpr std::uint64_t MonOSDPeerFeatures = 0x2e0106101284aa37ULL;
// Bits 1, 2, 4, 5, 14, 15, 16, 18, 20, 21, 23, 25, 28, 31, 33, 36, 39, 41, 42, 48, 49, 50, 57, 58, 59, 61
constexpr std::uint64_t MonPeerFeatures = 0x2e07069292b5c036ULL;
// Bits 0, 1, 2, 4, 5, 9, 11, 13, 14, 15, 18, 21, 23, 25, 28, 30, 36, 41, 42, 48, 57, 58, 59, 61
constexpr std::uint64_t OSDMonFeatures = 0x2e01061052a4ea37ULL;
// Bits 1, 2, 4, 5, 8, 9, 11, 12, 13, 15, 21, 23, 28, 42, 49, 50, 56, 57, 58, 59, 61
constexpr std::uint64_t OSDPublicFeatures = 0x2f06040010a0bb36ULL;
// Bits 1, 2, 4, 5, 9, 15, 18, 23, 25, 28, 41, 42, 48, 57, 58, 59, 61
constexpr std::uint64_t offlineMonFeatures = 0x2e01060012848236ULL;
}
