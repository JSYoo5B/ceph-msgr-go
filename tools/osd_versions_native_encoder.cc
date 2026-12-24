// Offline nested structures for the Tentacle and Umbrella OSD contracts.
// Use src/osd/osd_types.cc via the corresponding pinned native SDK.
#include "osd/osd_types.h"
#include "include/ceph_features.h"
#include <filesystem>
#include <fstream>
#include <stdexcept>

namespace {

void emit(const std::filesystem::path& file, pg_history_t& source) {
  ceph::buffer::list bl;
  source.encode(bl);
  pg_history_t decoded;
  auto p = bl.cbegin();
  decoded.decode(p);
  if (!p.end() || decoded.epoch_created != source.epoch_created)
    throw std::runtime_error("native history mismatch");
  std::ofstream out(file, std::ios::binary);
  out.exceptions(std::ios::badbit | std::ios::failbit);
  out << bl.to_str();
}
}

int main(int argc, char** argv) {
  if (argc != 2) return 1;
  const std::filesystem::path root(argv[1]);
  std::filesystem::create_directories(root);
  pg_history_t history;
  history.epoch_created = 17;
  history.last_epoch_clean = 29;
  emit(root / "history", history);

  pg_stat_t stat;
  stat.reported_epoch = 31;
  ceph::buffer::list stats;
  stat.encode(stats);
  auto p = stats.cbegin();
  pg_stat_t copy;
  copy.decode(p);
  if (!p.end() || copy.reported_epoch != 31) return 2;
  std::ofstream(root / "stats", std::ios::binary) << stats.to_str();

  ObjectRecoveryInfo info;
  info.size = 4096;
#if MSGR_CEPH_RELEASE == 21
  info.num_omap_keys = 42;
#endif
  ceph::buffer::list recovery;
  info.encode(recovery, CEPH_FEATURES_ALL);
  auto q = recovery.cbegin();
  ObjectRecoveryInfo decoded;
  decoded.decode(q, 3);
  if (!q.end() || decoded.size != 4096) return 3;
#if MSGR_CEPH_RELEASE == 21
  if (decoded.num_omap_keys != 42) return 4;
#endif
  std::ofstream(root / "recovery", std::ios::binary) << recovery.to_str();
}
