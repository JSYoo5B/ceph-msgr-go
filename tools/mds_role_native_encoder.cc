// Development-only wrapper around unchanged Ceph Tentacle v20.2.4 headers
// and ceph-common, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// LGPL-2.1 native implementation is invoked, not copied. No Go wire bytes
// are inputs. Every vector is produced by a fresh native message through the
// canonical Message::encode, and decoded again by a different fresh native
// object whose fields are checked before the vector is written.
//
// Vectors for the MDS daemon role's MON control traffic: MMDSBeacon as an
// MDS sends it in the boot state (with sys_info, a health metric and a
// CompatSet) and in the standby state, MMDSBeacon as a MON answers one
// (MDSMonitor::preprocess_beacon: default CompatSet, no health, the
// supported feature set), MMDSLoadTargets, MRemoveSnaps (the MON answers
// with a copy of the request's snaps, the same encoding), and MMDSMap as a
// MON sends an MDS on its MON session's negotiated features: the null map
// it answers a beacon of an unknown GID with
// (MDSMap::create_null_mdsmap) and the null map holding only a standby's
// own entry at its standby epoch (MDSMonitor::check_sub).
#include "native_features.h"
#include "include/ceph_features.h"
#include "messages/MMDSBeacon.h"
#include "messages/MMDSLoadTargets.h"
#include "messages/MMDSMap.h"
#include "messages/MRemoveSnaps.h"
#include "msg/async/frames_v2.h"
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>

namespace {
using Map = std::map<std::string, std::string>;
const char* fsid_text = "00112233-4455-6677-8899-aabbccddeeff";
// The MDS role's MON session mask (Go session.MDSMonFeatures), which a
// stock MON's supported set covers: what the MON encodes MMDSMap with.
const uint64_t mon_session_features = native_policy::MDSMonFeatures;
const mds_gid_t gid(4242);

void require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}
std::string hex(const std::string& input) {
  const char* digits = "0123456789abcdef";
  std::string out;
  for (unsigned char b : input) { out += digits[b >> 4]; out += digits[b & 15]; }
  return out;
}
void write(const std::filesystem::path& path, const std::string& value) {
  std::ofstream out(path, std::ios::binary);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out.write(value.data(), value.size());
}
uuid_d fsid() {
  uuid_d u;
  require(u.parse(fsid_text), "fsid parse");
  return u;
}

std::string emit(const std::filesystem::path& root, const std::string& name,
                 Message* message, uint64_t features, unsigned type,
                 unsigned version, unsigned compat, unsigned priority) {
  require(message->empty_payload(), "producer must start with an empty payload");
  message->set_seq(1);
  message->set_priority(priority);
  message->encode(features, MSG_CRC_ALL, true);
  const auto& h = message->get_header();
  const auto& footer = message->get_footer();
  require(h.type == type && h.version == version && h.compat_version == compat &&
          h.tid == 0 && h.middle_len == 0 && h.data_len == 0, "native envelope differs");
  ceph_msg_header2 h2{};
  h2.seq = h.seq; h2.tid = h.tid; h2.type = h.type;
  h2.priority = h.priority; h2.version = h.version; h2.data_off = h.data_off;
  h2.ack_seq = 3; h2.flags = footer.flags;
  h2.compat_version = h.compat_version; h2.reserved = h.reserved;
  auto frame = ceph::msgr::v2::MessageFrame::Encode(
      h2, message->get_payload(), message->get_middle(), message->get_data());
  write(root / (name + ".header.bin"),
        std::string(reinterpret_cast<const char*>(&frame.header()), sizeof(frame.header())));
  write(root / (name + ".front.bin"), message->get_payload().to_str());
  write(root / (name + ".middle.bin"), message->get_middle().to_str());
  write(root / (name + ".data.bin"), message->get_data().to_str());
  std::cout << name << " type=" << type << " v=" << version << " compat=" << compat
            << " front=" << uint32_t(h.front_len) << "\n";
  return message->get_payload().to_str();
}

template<class T>
boost::intrusive_ptr<T> redecode(const Message& source, const std::string& front) {
  auto decoded = ceph::make_message<T>();
  decoded->set_header(source.get_header());
  ceph::buffer::list copy;
  copy.append(front);
  decoded->set_payload(copy);
  decoded->decode_payload();
  return decoded;
}

void decoded(const std::filesystem::path& root, const std::string& name, const std::string& fields) {
  write(root / (name + ".decoded.json"), "{" + fields + "}\n");
}

CompatSet beacon_compat() {
  CompatSet compat = MDSMap::get_compat_set_default();
  compat.incompat.insert(CompatSet::Feature(62, "opaque-wire-feature"));
  return compat;
}

void beacons(const std::filesystem::path& root) {
  for (auto [name, state] : {std::pair<const char*, MDSMap::DaemonState>{"beacon-boot", MDSMap::STATE_BOOT},
                             std::pair<const char*, MDSMap::DaemonState>{"beacon-standby", MDSMap::STATE_STANDBY}}) {
    auto b = ceph::make_message<MMDSBeacon>(fsid(), gid, "go-a0", 12, state, 7, 0x3fff);
    b->set_compat(beacon_compat());
    MDSHealth health;
    health.metrics.push_back(MDSHealthMetric(MDS_HEALTH_TRIM, HEALTH_WARN, "behind on trimming"));
    health.metrics.back().metadata = Map{{"num_segments", "42"}, {"max_segments", "8"}};
    b->set_health(health);
    b->set_sys_info(Map{{"hostname", "h"}, {"arch", "x86_64"}});
    b->set_fs("cephfs");
    auto front = emit(root, name, b.get(), mon_session_features, MSG_MDS_BEACON, 8, 6, CEPH_MSG_PRIO_HIGH);
    auto d = redecode<MMDSBeacon>(*b, front);
    const bool boot = state == MDSMap::STATE_BOOT;
    require(d->get_fsid() == fsid() && d->get_global_id() == gid && d->get_name() == "go-a0" &&
            d->get_last_epoch_seen() == 12 && d->get_state() == state && d->get_seq() == 7 &&
            d->get_mds_features() == 0x3fff && d->get_compat().compare(beacon_compat()) == 0 &&
            d->get_health() == health && d->get_fs() == "cephfs" &&
            d->get_sys_info().size() == (boot ? 2u : 0u), "native beacon decode differs");
    decoded(root, name, "\"state\":" + std::to_string(int(state)) + ",\"sys_info\":" + (boot ? "true" : "false"));
  }

  // The MON's answer: MDSMonitor::preprocess_beacon's construction.
  auto reply = ceph::make_message<MMDSBeacon>(fsid(), gid, "go-a0", 31, MDSMap::STATE_STANDBY, 7,
                                              CEPH_FEATURES_SUPPORTED_DEFAULT);
  auto front = emit(root, "beacon-reply", reply.get(), mon_session_features, MSG_MDS_BEACON, 8, 6, CEPH_MSG_PRIO_HIGH);
  auto d = redecode<MMDSBeacon>(*reply, front);
  require(d->get_global_id() == gid && d->get_last_epoch_seen() == 31 && d->get_seq() == 7 &&
          d->get_state() == MDSMap::STATE_STANDBY && d->get_mds_features() == CEPH_FEATURES_SUPPORTED_DEFAULT &&
          d->get_health().metrics.empty() && d->get_fs().empty(), "native beacon reply decode differs");
  decoded(root, "beacon-reply", "\"features\":" + std::to_string(uint64_t(CEPH_FEATURES_SUPPORTED_DEFAULT)));
}

void targets(const std::filesystem::path& root) {
  std::set<mds_rank_t> ranks{0, 2};
  auto t = ceph::make_message<MMDSLoadTargets>(gid, ranks);
  auto front = emit(root, "load-targets", t.get(), mon_session_features, MSG_MDS_OFFLOAD_TARGETS, 1, 1, CEPH_MSG_PRIO_DEFAULT);
  auto d = redecode<MMDSLoadTargets>(*t, front);
  require(d->global_id == gid && d->targets == ranks, "native load targets decode differs");
  decoded(root, "load-targets", "\"targets\":[0,2]");
}

void snaps(const std::filesystem::path& root) {
  std::map<int, std::vector<snapid_t>> request{{1, {snapid_t(2)}}, {3, {snapid_t(9), snapid_t(4)}}};
  const auto expected = request;
  auto r = ceph::make_message<MRemoveSnaps>(request);
  auto front = emit(root, "remove-snaps", r.get(), mon_session_features, MSG_REMOVE_SNAPS, 1, 1, CEPH_MSG_PRIO_DEFAULT);
  auto d = redecode<MRemoveSnaps>(*r, front);
  require(d->snaps.size() == expected.size() && d->version == 0, "native remove snaps decode differs");
  for (const auto& [pool, ids] : expected) require(d->snaps.at(pool) == ids, "native remove snaps entries differ");
  // OSDMonitor::preprocess_remove_snaps answers with a fresh MRemoveSnaps
  // holding the request's snaps.
  auto reply = ceph::make_message<MRemoveSnaps>();
  reply->snaps = d->snaps;
  auto reply_front = emit(root, "remove-snaps-reply", reply.get(), mon_session_features, MSG_REMOVE_SNAPS, 1, 1, CEPH_MSG_PRIO_DEFAULT);
  require(reply_front == front, "native remove snaps reply differs from the request");
  decoded(root, "remove-snaps", "\"pools\":[1,3]");
  decoded(root, "remove-snaps-reply", "\"pools\":[1,3]");
}

// StandbyMap is MDSMonitor::check_sub's null map for a standby MDS: the
// null map with the daemon's own entry at its standby epoch.
struct StandbyMap : MDSMap {
  StandbyMap() : MDSMap(MDSMap::create_null_mdsmap()) {
    mds_info_t info;
    info.global_id = gid;
    info.name = "go-a0";
    info.rank = MDS_RANK_NONE;
    info.state = MDSMap::STATE_STANDBY;
    info.state_seq = 3;
    entity_addr_t a;
    require(a.parse("v2:192.0.2.7:6800/9"), "fixture address parse");
    info.addrs.v = {a};
    info.mds_features = 0x3fff;
    info.join_fscid = FS_CLUSTER_ID_NONE;
    info.compat = MDSMap::get_compat_set_default();
    mds_info[gid] = info;
    epoch = 12;
  }
};

void maps(const std::filesystem::path& root) {
  const MDSMap null_map = MDSMap::create_null_mdsmap();
  const StandbyMap standby;
  for (auto [name, map] : {std::pair<const char*, const MDSMap*>{"mdsmap-null", &null_map},
                           std::pair<const char*, const MDSMap*>{"mdsmap-standby", &standby}}) {
    auto m = ceph::make_message<MMDSMap>(fsid(), *map);
    auto front = emit(root, name, m.get(), mon_session_features, CEPH_MSG_MDS_MAP, 2, 1, CEPH_MSG_PRIO_DEFAULT);
    auto d = redecode<MMDSMap>(*m, front);
    MDSMap got;
    got.decode(d->get_encoded());
    require(d->fsid == fsid() && d->get_epoch() == map->get_epoch() && got.get_epoch() == map->get_epoch() &&
            got.get_mds_info().size() == map->get_mds_info().size(), "native MDSMap decode differs");
    std::string self = "null";
    if (got.get_mds_info().size() == 1) {
      const auto& info = got.get_mds_info_gid(gid);
      require(info.name == "go-a0" && info.rank == MDS_RANK_NONE && info.state == MDSMap::STATE_STANDBY &&
              info.state_seq == 3 && info.addrs == map->get_mds_info_gid(gid).addrs && info.mds_features == 0x3fff,
              "native standby entry decode differs");
      self = "{\"gid\":4242,\"state\":" + std::to_string(int(info.state)) + "}";
    }
    decoded(root, name, "\"epoch\":" + std::to_string(got.get_epoch()) + ",\"self\":" + self +
            ",\"encoded_map_hex\":\"" + hex(d->get_encoded().to_str()) + "\"");
  }
}
}

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: mds_role_native_encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    std::filesystem::create_directories(root);
    beacons(root);
    targets(root);
    snaps(root);
    maps(root);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
