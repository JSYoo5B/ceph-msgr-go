// Development-only oracle invoking the unchanged LGPL-2.1 Ceph encoders
// pinned in ceph_releases.json for Tentacle v20.2.4 and Umbrella v21.2.2.
#include "native_features.h"
#include "include/ceph_fs.h"
#include "include/filepath.h"
#include "messages/MHeartbeat.h"
#include "messages/MInodeFileCaps.h"
#include "messages/MLock.h"
#include "messages/MMDSMetrics.h"
#include "messages/MMDSPeerRequest.h"
#include "messages/MMDSPing.h"
#include "messages/MMDSQuiesceDbAck.h"
#include "messages/MMDSQuiesceDbListing.h"
#include "messages/MMDSScrub.h"
#include "messages/MMDSScrubStats.h"
#include "messages/MMDSTableRequest.h"
#include "msg/async/frames_v2.h"
#include <filesystem>
#include <fstream>

namespace {
void save(const std::filesystem::path& path, const std::string& bytes) {
  std::ofstream file(path, std::ios::binary);
  file.exceptions(std::ios::failbit | std::ios::badbit);
  file.write(bytes.data(), bytes.size());
  file.close();
}

template<class T>
void emit(const std::filesystem::path& root, const std::string& name,
          boost::intrusive_ptr<T> msg) {
  constexpr auto features = native_policy::MDSPeerFeatures;
  msg->set_seq(1);
  msg->set_priority(CEPH_MSG_PRIO_DEFAULT);
  msg->Message::encode(features, MSG_CRC_ALL, true);
  const auto& h = msg->get_header();
  if (h.middle_len || h.data_len) throw std::runtime_error(name);
  ceph_msg_header2 header{};
  header.seq = h.seq;
  header.tid = h.tid;
  header.type = h.type;
  header.priority = h.priority;
  header.version = h.version;
  header.data_off = h.data_off;
  header.ack_seq = 3;
  header.flags = msg->get_footer().flags;
  header.compat_version = h.compat_version;
  header.reserved = h.reserved;
  auto frame = ceph::msgr::v2::MessageFrame::Encode(
      header, msg->get_payload(), msg->get_middle(), msg->get_data());
  auto other = ceph::make_message<T>();
  other->set_header(h);
  auto copy = msg->get_payload();
  other->set_payload(copy);
  if constexpr (std::is_same_v<T, MMDSQuiesceDbListing>) {
    QuiesceDbPeerListing listing;
    other->decode_payload_into(listing);
    other = ceph::make_message<T>(std::move(listing));
  } else if constexpr (std::is_same_v<T, MMDSQuiesceDbAck>) {
    QuiesceDbPeerAck ack;
    other->decode_payload_into(ack);
    other = ceph::make_message<T>(std::move(ack));
  } else {
    other->decode_payload();
    other->clear_payload();
  }
  other->Message::encode(features, MSG_CRC_ALL, true);
  if (other->get_payload().to_str() != msg->get_payload().to_str())
    throw std::runtime_error("native re-encode differs for " + name);
  save(root / (name + ".header"), std::string(
      reinterpret_cast<const char*>(&frame.header()), sizeof(frame.header())));
  save(root / (name + ".front"), msg->get_payload().to_str());
}
}

int main(int argc, char** argv) {
  if (argc != 2) return 2;
  std::filesystem::path root(argv[1]);
  std::filesystem::create_directories(root);
  const metareqid_t req(entity_name_t::MDS(1), 31);
  auto peer = ceph::make_message<MMDSPeerRequest>(req, 3, -2);
  peer->get_object_info().ino = 90;
  peer->get_object_info().snapid = 12;
  peer->get_authpins().push_back(peer->get_object_info());
  peer->witnesses.insert(2);
  peer->alternate_name = "alt";
  emit(root, "peer", peer);
  auto lock = ceph::make_message<MLock>(-3, 1);
  lock->set_reqid(req);
  lock->get_object_info() = peer->get_object_info();
  lock->get_data().append("lock");
  emit(root, "lock", lock);
  emit(root, "caps", ceph::make_message<MInodeFileCaps>(inodeno_t(90), 17));
  auto table = ceph::make_message<MMDSTableRequest>(1, -4, 37, 91);
  table->bl.append("table");
  emit(root, "table", table);
  mds_load_t load;
  load.req_rate = 2.5;
  auto beat = ceph::make_message<MHeartbeat>(load, 7);
  beat->get_import_map()[1] = 1.5;
  emit(root, "heartbeat", beat);
  emit(root, "ping", ceph::make_message<MMDSPing>(53));
  metrics_message_t metrics(53, 1);
  entity_addr_t addr;
  if (!addr.parse("v2:192.0.2.19:6800/31")) return 3;
  auto& client = metrics.client_metrics_map[entity_inst_t(entity_name_t::CLIENT(92), addr)];
  client.cap_hit_metric.hits = 35;
  client.read_latency_metric.updated = true;
#if MSGR_CEPH_RELEASE == 21
  auto& sub = metrics.subvolume_metrics.emplace_back();
  sub.subvolume_path = "/volumes/test";
  sub.read_ops = 17;
  sub.write_ops = 29;
  sub.quota_bytes = 8192;
  sub.used_bytes = 3072;
  metrics.rank_metrics.cpu_usage_percent = 41;
  metrics.rank_metrics.open_requests = 73;
#endif
  emit(root, "metrics", ceph::make_message<MMDSMetrics>(metrics));
  emit(root, "scrub", ceph::make_message<MMDSScrub>(
      1, inodeno_t(22), fragset_t{}, "tag", inodeno_t(19), true));
  emit(root, "stats", ceph::make_message<MMDSScrubStats>(14, std::set<std::string>{"tag"}, true));
  QuiesceDbPeerListing listing;
  listing.origin = mds_gid_t(49);
  listing.db.db_version = {7, 12};
  listing.db.sets["set"].version = 9;
  emit(root, "listing", ceph::make_message<MMDSQuiesceDbListing>(std::move(listing)));
  QuiesceDbPeerAck ack;
  ack.origin = mds_gid_t(49);
  ack.diff_map.db_version = {7, 12};
  ack.diff_map.roots["file:/"] = QuiesceMap::RootInfo{};
  emit(root, "ack", ceph::make_message<MMDSQuiesceDbAck>(std::move(ack)));
}
