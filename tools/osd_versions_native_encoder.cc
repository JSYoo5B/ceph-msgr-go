// Offline nested structures for the Tentacle and Umbrella OSD contracts.
// Use src/osd/osd_types.cc and src/osd/ECMsgTypes.cc via the corresponding
// pinned native SDK.
#include "osd/ECMsgTypes.h"
#include "osd/osd_types.h"
#include "include/ceph_features.h"
#include <boost/tuple/tuple_comparison.hpp>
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

void write(const std::filesystem::path& file, const ceph::buffer::list& bl) {
  std::ofstream out(file, std::ios::binary);
  out.exceptions(std::ios::badbit | std::ios::failbit);
  out << bl.to_str();
}

void require(bool held, const char* what) {
  if (!held) throw std::runtime_error(what);
}

// The first recovery read of one object and its answer. On Umbrella they carry
// the OMAP request and a complete OMAP with a header and one key.
void erasure(const std::filesystem::path& root) {
  const hobject_t object(object_t("ec-object"), "", CEPH_NOSNAP, 0x15, 5, "");
  const auto features = CEPH_FEATURES_ALL;

  ECSubRead read;
  read.from = pg_shard_t(1, shard_id_t(0));
  read.tid = 0x6622;
  read.to_read[object].push_back(boost::make_tuple(uint64_t(0), uint64_t(4096), uint32_t(0)));
  read.attrs_to_read.insert(object);
  read.subchunks[object].push_back(std::make_pair(0, 1));
#if MSGR_CEPH_RELEASE == 21
  read.omap_read_from[object] = std::make_pair(std::string("after"), uint64_t(8192));
  read.omap_headers_to_read.insert(object);
#endif
  ceph::buffer::list request;
  read.encode(request, features);
  ECSubRead asked;
  auto p = request.cbegin();
  asked.decode(p);
  require(p.end() && asked.from == read.from && asked.tid == read.tid && asked.to_read == read.to_read &&
          asked.attrs_to_read == read.attrs_to_read && asked.subchunks == read.subchunks, "native EC read mismatch");
#if MSGR_CEPH_RELEASE == 21
  require(asked.omap_read_from == read.omap_read_from && asked.omap_headers_to_read == read.omap_headers_to_read,
          "native EC read OMAP mismatch");
#endif
  write(root / "ec_read", request);

  ECSubReadReply reply;
  reply.from = pg_shard_t(3, shard_id_t(2));
  reply.tid = 0x6622;
  ceph::buffer::list chunk, attribute;
  chunk.append(std::string(16, '\x29'));
  attribute.append("object-info");
  reply.buffers_read[object].push_back(std::make_pair(uint64_t(0), chunk));
  reply.attrs_read[object]["_"] = attribute;
#if MSGR_CEPH_RELEASE == 21
  ceph::buffer::list header, value;
  header.append("omap-header");
  value.append("omap-value");
  reply.omap_headers_read[object] = header;
  reply.omap_entries_read[object]["key"] = value;
  reply.omaps_complete[object] = true;
#endif
  ceph::buffer::list payload, data;
  reply.encode(payload, data, features);
  ECSubReadReply answered;
  auto q = payload.cbegin();
  auto d = data.cbegin();
  answered.decode(q, d);
  require(q.end() && d.end() && answered.from == reply.from && answered.tid == reply.tid &&
          answered.buffers_read == reply.buffers_read && answered.attrs_read == reply.attrs_read, "native EC reply mismatch");
#if MSGR_CEPH_RELEASE == 21
  require(answered.omap_headers_read == reply.omap_headers_read && answered.omap_entries_read == reply.omap_entries_read &&
          answered.omaps_complete == reply.omaps_complete, "native EC reply OMAP mismatch");
#endif
  write(root / "ec_read_reply", payload);
  write(root / "ec_read_reply_data", data);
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
  erasure(root);
}
