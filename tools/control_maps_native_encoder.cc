// Offline client map payloads from the pinned Reef and Tentacle SDKs.
// See src/messages/MMonMap.h and src/messages/MMgrMap.h in both tags.
#include "messages/MMonMap.h"
#include "messages/MMgrMap.h"
#include "include/ceph_features.h"
#include <filesystem>
#include <fstream>
#include <stdexcept>

namespace {
template<class T>
auto emit(const std::filesystem::path& file, T& source) {
  source.encode(CEPH_FEATURES_ALL, MSG_CRC_ALL, true);
  auto decoded = ceph::make_message<T>();
  decoded->set_header(source.get_header());
  ceph::buffer::list payload(source.get_payload());
  decoded->set_payload(payload);
  decoded->decode_payload();
  std::ofstream out(file, std::ios::binary);
  out.exceptions(std::ios::badbit | std::ios::failbit);
  out << source.get_payload().to_str();
  return decoded;
}
}

int main(int argc, char** argv) {
  if (argc != 2) return 1;
  const std::filesystem::path root(argv[1]);
  std::filesystem::create_directories(root);
  MonMap mon;
  mon.epoch = 17;
  mon.min_mon_release = static_cast<ceph_release_t>(MSGR_CEPH_RELEASE);
  entity_addr_t addr;
  if (!mon.fsid.parse("00112233-4455-6677-8899-aabbccddeeff") ||
      !addr.parse("v2:192.0.2.10:3300/42")) return 2;
  entity_addrvec_t addrs;
  addrs.v.push_back(addr);
  mon.add("a", addrs);
  ceph::buffer::list blob;
  mon.encode(blob, CEPH_FEATURES_ALL);
  auto mm = ceph::make_message<MMonMap>(blob);
  auto decoded = emit(root / "mon", *mm);
  MonMap got;
  got.decode(decoded->monmapbl);
  if (got.epoch != mon.epoch || got.min_mon_release != mon.min_mon_release ||
      got.fsid != mon.fsid) return 3;

  MgrMap mgr;
  mgr.epoch = 23;
  mgr.available = true;
  mgr.active_gid = 4242;
  mgr.active_name = "mgr-a";
  if (!addr.parse("v2:192.0.2.11:6800/43")) return 4;
  mgr.active_addrs.v.push_back(addr);
  auto message = ceph::make_message<MMgrMap>(mgr);
  auto reply = emit(root / "mgr", *message);
  const auto& result = reply->get_map();
  if (result.epoch != mgr.epoch || result.active_gid != mgr.active_gid ||
      result.active_addrs != mgr.active_addrs) return 5;
}
