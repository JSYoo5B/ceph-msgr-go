// Development-only wrapper around unchanged Ceph Tentacle v20.2.4 headers
// and ceph-common, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// LGPL-2.1 native implementation is invoked, not copied. No Go wire bytes
// are inputs. Every vector is produced by a fresh native message through the
// canonical Message::encode with the stated session features, and decoded
// again by a different fresh native object whose fields are checked before
// the vector is written.
//
// Vectors for client traffic at an accepting MDS that the CLIENT-side
// vectors (mds_session, mds_request, mds_reconnect and mds_caps) do not
// already cover, each in the direction and form a stock peer writes it:
//
//   - from a client: MClientRequest with request head versions 1 and 2 (an
//     MDS whose CephFS features lack 32BITS_RETRY_FWD, or HAS_OWNER_UIDGID),
//     MClientReconnect 3 (a session with MDSENC to an MDS without
//     MULTI_RECONNECT; set_encoding_version(0) as Client::send_reconnect
//     does), MClientReclaim RESET and FINISH (Client::start_reclaim and
//     finish_reclaim) and MClientMetrics with every payload type
//     Client::update_metrics sends;
//   - from an MDS: MClientCaps GRANT on a session without MDS_INLINE_DATA
//     (the inline data is dropped) and MClientReclaimReply with a
//     two-address vector (Server::handle_client_reclaim).
#include "include/ceph_features.h"
#include "include/cephfs/metrics/Types.h"
#include "mds/cephfs_features.h"
#include "messages/MClientCaps.h"
#include "messages/MClientMetrics.h"
#include "messages/MClientReclaim.h"
#include "messages/MClientReclaimReply.h"
#include "messages/MClientReconnect.h"
#include "messages/MClientRequest.h"
#include "msg/async/frames_v2.h"
#include <filesystem>
#include <vector>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>

namespace {
// A stock client and a stock MDS negotiate CEPH_FEATURES_SUPPORTED_DEFAULT.
const uint64_t session_features = CEPH_FEATURES_SUPPORTED_DEFAULT;
const uint64_t no_inline_features = CEPH_FEATURES_SUPPORTED_DEFAULT & ~CEPH_FEATURE_MDS_INLINE_DATA;

void require(bool condition, const std::string& reason) {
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

// emit encodes a fresh message once through Message::encode and writes its
// segments, a MessageFrame header projection (sequence 1, ACK 3) and the
// features it was encoded with.
void emit(const std::filesystem::path& root, const std::string& name, Message* message,
          uint64_t features, unsigned type, unsigned version, unsigned compat,
          unsigned priority, uint64_t tid) {
  require(message->empty_payload() && message->get_middle().length() == 0, name + ": producer must start empty");
  message->set_seq(1);
  // AsyncConnection::send_message gives a message without its own priority
  // the messenger default, CEPH_MSG_PRIO_DEFAULT; MClientMetrics sets its own.
  if (!message->get_priority()) message->set_priority(CEPH_MSG_PRIO_DEFAULT);
  message->encode(features, MSG_CRC_ALL, true);
  const auto& h = message->get_header();
  const auto& footer = message->get_footer();
  require(h.type == type && h.version == version && h.compat_version == compat &&
          h.priority == priority && h.tid == tid &&
          h.front_len == message->get_payload().length() &&
          h.middle_len == message->get_middle().length() &&
          h.data_len == message->get_data().length(), name + ": native envelope differs");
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
  write(root / (name + ".features.txt"), std::to_string(features) + "\n");
  std::cout << name << " type=" << type << " v=" << version << " compat=" << compat
            << " front=" << uint32_t(h.front_len) << "\n";
}

// redecode gives a different fresh native object the encoded header and
// copies of every segment, then runs its decode_payload.
template<class T>
boost::intrusive_ptr<T> redecode(const Message& source) {
  auto decoded = ceph::make_message<T>();
  decoded->set_header(source.get_header());
  ceph::buffer::list front, middle, data;
  front.append(source.get_payload().to_str());
  middle.append(source.get_middle().to_str());
  data.append(source.get_data().to_str());
  decoded->set_payload(front);
  decoded->set_middle(middle);
  decoded->set_data(data);
  decoded->decode_payload();
  return decoded;
}

void decoded(const std::filesystem::path& root, const std::string& name, const std::string& fields) {
  write(root / (name + ".decoded.json"), "{" + fields + "}\n");
}
std::string kv(const std::string& key, uint64_t value) { return "\"" + key + "\":" + std::to_string(value); }
std::string ks(const std::string& key, const std::string& value) { return "\"" + key + "\":\"" + value + "\""; }

ceph::buffer::list flock_blob() {
  // ceph_filelock records as Client::encode_cap_locks would carry them; the
  // MDS treats the blob as opaque here.
  ceph::buffer::list bl;
  using ceph::encode;
  encode(uint32_t(1), bl);
  ceph_filelock lock{};
  lock.start = 0;
  lock.length = 100;
  lock.client = 4242;
  lock.owner = 0x9999;
  lock.pid = 77;
  lock.type = CEPH_LOCK_SHARED;
  encode(lock, bl);
  encode(uint32_t(0), bl);
  return bl;
}

void requests(const std::filesystem::path& root) {
  // Head version 1: the MDS's CephFS features lack 32BITS_RETRY_FWD.
  auto v1 = ceph::make_message<MClientRequest>(CEPH_MDS_OP_MKDIR, feature_bitset_t());
  v1->set_tid(0x51);
  v1->set_mdsmap_epoch(9);
  v1->set_oldest_client_tid(0x50);
  v1->set_retry_attempt(3);
  v1->inc_num_fwd();
  v1->set_caller_uid(1000);
  v1->set_caller_gid(1001);
  v1->head.ino = 0x10000000009;
  v1->head.args.mkdir.mode = 040755;
  v1->set_filepath(filepath("newdir", inodeno_t(0x10000000000)));
  {
    ceph_mds_request_release rel{};
    rel.ino = 0x10000000000;
    rel.cap_id = 0x7777;
    rel.caps = CEPH_CAP_PIN | CEPH_CAP_FILE_SHARED;
    rel.wanted = CEPH_CAP_PIN;
    rel.seq = 4;
    rel.issue_seq = 3;
    rel.mseq = 1;
    rel.dname_seq = 2;
    v1->releases.push_back(MClientRequest::Release(rel, "newdir"));
  }
  v1->set_stamp(utime_t(1700000700, 11));
  gid_t gids[] = {1001, 1002};
  v1->set_gid_list(2, gids);
  v1->set_alternate_name(std::string("alt-newdir"));
  emit(root, "request-head-v1", v1.get(), session_features, CEPH_MSG_CLIENT_REQUEST, 6, 1, CEPH_MSG_PRIO_DEFAULT, 0x51);
  auto d1 = redecode<MClientRequest>(*v1);
  require(d1->head.version == 1 && d1->get_retry_attempt() == 3 && d1->get_num_fwd() == 1 &&
          d1->get_owner_uid() == 1000 && d1->get_owner_gid() == 1001 && d1->releases.size() == 1 &&
          d1->releases[0].dname == "newdir" && d1->get_path() == "newdir" &&
          d1->get_caller_gid_list().size() == 2 && d1->get_alternate_name() == "alt-newdir" &&
          d1->get_stamp() == utime_t(1700000700, 11), "native head v1 request decode differs");
  decoded(root, "request-head-v1", kv("head_version", d1->head.version) + "," + kv("retry", d1->get_retry_attempt()) +
          "," + kv("forward", d1->get_num_fwd()) + "," + kv("owner_uid", d1->get_owner_uid()) + "," +
          kv("releases", d1->releases.size()) + "," + ks("path", d1->get_path()));

  // Head version 2: 32BITS_RETRY_FWD without HAS_OWNER_UIDGID; a retry
  // count above 255 shows the legacy byte truncation, and the setxattr value
  // travels in the data segment.
  auto v2 = ceph::make_message<MClientRequest>(
      CEPH_MDS_OP_SETXATTR, feature_bitset_t(std::vector<size_t>{CEPHFS_FEATURE_32BITS_RETRY_FWD}));
  v2->set_tid(0x52);
  v2->set_mdsmap_epoch(10);
  v2->set_oldest_client_tid(0x50);
  v2->set_retry_attempt(300);
  v2->inc_num_fwd();
  v2->inc_num_fwd();
  v2->set_caller_uid(2000);
  v2->set_caller_gid(2001);
  v2->head.args.setxattr.flags = 1;
  v2->set_osdmap_epoch(33);
  v2->set_filepath(filepath(inodeno_t(0x10000000001)));
  v2->set_string2("user.key");
  v2->set_stamp(utime_t(1700000701, 12));
  {
    ceph::buffer::list value;
    value.append("xattr-value");
    v2->set_data(value);
  }
  emit(root, "request-head-v2", v2.get(), session_features, CEPH_MSG_CLIENT_REQUEST, 6, 1, CEPH_MSG_PRIO_DEFAULT, 0x52);
  auto d2 = redecode<MClientRequest>(*v2);
  require(d2->head.version == 2 && d2->get_retry_attempt() == 300 && d2->head.num_retry == uint8_t(300) &&
          d2->get_num_fwd() == 2 && d2->get_owner_uid() == 2000 && d2->get_path2() == "user.key" &&
          d2->get_osdmap_epoch() == 33 && d2->get_data().to_str() == "xattr-value",
          "native head v2 request decode differs");
  decoded(root, "request-head-v2", kv("head_version", d2->head.version) + "," + kv("retry", d2->get_retry_attempt()) +
          "," + kv("legacy_retry", d2->head.num_retry) + "," + kv("forward", d2->get_num_fwd()) + "," +
          kv("owner_uid", d2->get_owner_uid()) + "," + ks("path2", d2->get_path2()));
}

void reconnect(const std::filesystem::path& root) {
  auto m = ceph::make_message<MClientReconnect>();
  m->set_encoding_version(0);
  ceph::buffer::list none, locks = flock_blob();
  // add_cap claims the lock buffer, so keep its bytes for the decode check.
  const std::string lock_bytes = locks.to_str();
  m->add_cap(inodeno_t(0x10000000001), 0x7777, inodeno_t(0x10000000000), "file", CEPH_CAP_FILE_RD,
             CEPH_CAP_PIN | CEPH_CAP_FILE_SHARED, inodeno_t(0x10000000000), snapid_t(5), locks);
  m->add_cap(inodeno_t(0x10000000000), 0x7778, inodeno_t(1), "dir", 0, CEPH_CAP_PIN,
             inodeno_t(1), snapid_t(CEPH_NOSNAP), none);
  // The realm is recorded by the client but the version-3 encoder drops it.
  m->add_snaprealm(inodeno_t(0x10000000000), snapid_t(4), inodeno_t(1));
  emit(root, "reconnect-v3", m.get(), session_features, CEPH_MSG_CLIENT_RECONNECT, 3, 3, CEPH_MSG_PRIO_DEFAULT, 0);
  require(m->get_payload().length() == 0 && m->get_data().length() != 0, "reconnect v3 is not in the data segment");
  auto d = redecode<MClientReconnect>(*m);
  require(d->caps.size() == 2, "native reconnect v3 caps: " + std::to_string(d->caps.size()));
  require(d->realms.empty() && !d->has_more(), "native reconnect v3 realms: " + std::to_string(d->realms.size()));
  require(d->caps.at(inodeno_t(0x10000000001)).flockbl.to_str() == lock_bytes, "native reconnect v3 flock");
  require(d->caps.at(inodeno_t(0x10000000000)).path == "dir", "native reconnect v3 path");
  decoded(root, "reconnect-v3", kv("caps", d->caps.size()) + "," + kv("realms", d->realms.size()) + "," +
          ks("flock_hex", hex(lock_bytes)));
}

void reclaims(const std::filesystem::path& root) {
  auto reset = ceph::make_message<MClientReclaim>("4f5c0a7e-uuid-of-client", CEPH_RECLAIM_RESET);
  emit(root, "reclaim-reset", reset.get(), session_features, CEPH_MSG_CLIENT_RECLAIM, 1, 1, CEPH_MSG_PRIO_DEFAULT, 0);
  auto d = redecode<MClientReclaim>(*reset);
  require(d->get_uuid() == "4f5c0a7e-uuid-of-client" && d->get_flags() == CEPH_RECLAIM_RESET, "native reclaim decode differs");
  decoded(root, "reclaim-reset", ks("uuid", std::string(d->get_uuid())) + "," + kv("flags", d->get_flags()));

  auto finish = ceph::make_message<MClientReclaim>("", MClientReclaim::FLAG_FINISH);
  emit(root, "reclaim-finish", finish.get(), session_features, CEPH_MSG_CLIENT_RECLAIM, 1, 1, CEPH_MSG_PRIO_DEFAULT, 0);
  auto f = redecode<MClientReclaim>(*finish);
  require(f->get_uuid().empty() && f->get_flags() == MClientReclaim::FLAG_FINISH, "native reclaim finish decode differs");
  decoded(root, "reclaim-finish", ks("uuid", "") + "," + kv("flags", f->get_flags()));

  // Server::handle_client_reclaim answers with the target session's
  // addresses and the OSD map epoch.
  auto reply = ceph::make_message<MClientReclaimReply>(0);
  reply->set_epoch(42);
  entity_addr_t a2, a1;
  require(a2.parse("v2:192.0.2.9:6800/77") && a1.parse("v1:[2001:db8::9]:6801/78"), "fixture address parse");
  entity_addrvec_t addrs;
  addrs.v = {a2, a1};
  reply->set_addrs(addrs);
  emit(root, "reclaim-reply", reply.get(), session_features, CEPH_MSG_CLIENT_RECLAIM_REPLY, 1, 1, CEPH_MSG_PRIO_DEFAULT, 0);
  auto r = redecode<MClientReclaimReply>(*reply);
  require(r->get_result() == 0 && r->get_epoch() == 42 && r->get_addrs().v.size() == 2 &&
          r->get_addrs().v[0] == a2 && r->get_addrs().v[1] == a1, "native reclaim reply decode differs");
  decoded(root, "reclaim-reply", kv("epoch", r->get_epoch()) + "," + kv("addresses", r->get_addrs().v.size()));
}

void metrics(const std::filesystem::path& root) {
  std::vector<ClientMetricMessage> updates{
      ClientMetricMessage(CapInfoPayload(11, 12, 13)),
      ClientMetricMessage(ReadLatencyPayload(utime_t(1, 2), utime_t(3, 4), 5, 6)),
      ClientMetricMessage(WriteLatencyPayload(utime_t(7, 8), utime_t(9, 10), 11, 12)),
      ClientMetricMessage(MetadataLatencyPayload(utime_t(13, 14), utime_t(15, 16), 17, 18)),
      ClientMetricMessage(DentryLeasePayload(19, 20, 21)),
      ClientMetricMessage(OpenedFilesPayload(22, 23)),
      ClientMetricMessage(PinnedIcapsPayload(24, 25)),
      ClientMetricMessage(OpenedInodesPayload(26, 27)),
      ClientMetricMessage(ReadIoSizesPayload(28, 29)),
      ClientMetricMessage(WriteIoSizesPayload(30, 31))};
  auto m = ceph::make_message<MClientMetrics>(std::move(updates));
  emit(root, "metrics", m.get(), session_features, CEPH_MSG_CLIENT_METRICS, 1, 1, CEPH_MSG_PRIO_HIGH - 1, 0);
  auto d = redecode<MClientMetrics>(*m);
  require(d->updates.size() == 10, "native metrics decode differs");
  std::string types;
  for (const auto& u : d->updates) {
    types += (types.empty() ? "" : ",") +
             std::to_string(boost::apply_visitor([](const auto& p) { return uint32_t(p.get_type()); }, u.payload));
  }
  decoded(root, "metrics", "\"types\":[" + types + "]");
}

void caps(const std::filesystem::path& root) {
  // A GRANT as Locker::issue_caps would build it, on a session without
  // MDS_INLINE_DATA: the inline data set on the message is not written.
  auto grant = ceph::make_message<MClientCaps>(
      CEPH_CAP_OP_GRANT, inodeno_t(0x10000000001), inodeno_t(0x10000000000), uint64_t(0x7777), ceph_seq_t(11),
      CEPH_CAP_PIN | CEPH_CAP_FILE_SHARED | CEPH_CAP_FILE_RD, CEPH_CAP_FILE_RD, 0, ceph_seq_t(1), ceph_seq_t(2), epoch_t(19));
  grant->head.uid = 1000;
  grant->head.gid = 1001;
  grant->head.mode = 0100644;
  grant->head.nlink = 1;
  grant->size = 4096;
  grant->max_size = 4194304;
  grant->mtime = utime_t(1700000800, 1);
  grant->atime = utime_t(1700000800, 2);
  grant->ctime = utime_t(1700000800, 3);
  {
    file_layout_t layout(4194304, 1, 4194304);
    layout.pool_id = 2;
    grant->set_layout(layout);
  }
  grant->inline_version = 6;
  grant->inline_data.append("dropped");
  grant->btime = utime_t(1700000000, 5);
  grant->change_attr = 3;
  emit(root, "caps-grant-no-inline", grant.get(), no_inline_features, CEPH_MSG_CLIENT_CAPS, 12, 1, CEPH_MSG_PRIO_DEFAULT, 0);
  auto d = redecode<MClientCaps>(*grant);
  require(d->get_op() == CEPH_CAP_OP_GRANT && d->inline_version == 6 && d->inline_data.length() == 0 &&
          d->get_size() == 4096 && d->get_layout().pool_id == 2 && d->osd_epoch_barrier == 19,
          "native caps decode differs");
  decoded(root, "caps-grant-no-inline", kv("inline_version", d->inline_version) + "," +
          kv("inline_data_bytes", d->inline_data.length()));
}

}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: mds_server_native_encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    std::filesystem::create_directories(root);
    requests(root);
    reconnect(root);
    reclaims(root);
    metrics(root);
    caps(root);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
