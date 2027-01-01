#pragma once
// Byte output shared by the offline client and daemon encoders.
#include "include/buffer.h"
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

namespace native_vector {
inline std::string hex(const std::string& bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  for (unsigned char byte : bytes) {
    result += digits[byte >> 4];
    result += digits[byte & 15];
  }
  return result;
}

inline std::string hex(const std::vector<uint8_t>& bytes) {
  return hex(std::string(bytes.begin(), bytes.end()));
}

inline void write_segment(const std::filesystem::path& path,
                          const std::string& bytes) {
  std::ofstream out(path, std::ios::binary);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out.write(bytes.data(), bytes.size());
}

inline void write_segment(const std::filesystem::path& path,
                          const ceph::buffer::list& segment) {
  write_segment(path, segment.to_str());
}

}  // namespace native_vector
