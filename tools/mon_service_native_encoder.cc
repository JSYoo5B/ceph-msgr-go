// Development-only wrapper around unchanged Ceph Tentacle v20.2.4 headers
// and ceph-common, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// LGPL-2.1 native implementation is invoked, not copied. No Go wire bytes
// are inputs. Every message vector is produced by a fresh native message
// through the canonical Message::encode and decoded again by a different
// fresh native object whose fields are checked before the vector is written.
//
// Vectors for the MON role's quorum, synchronization and service messages
// (internal/monrole parts 2 and 3):
// - MON to MON, encoded with the Go MON-peer mask (session.MonPeerFeatures):
//   every op of MMonProbe, MMonSync, MMonElection, MMonPing (with and
//   without padding), MMonPaxos, MMonJoin, MForward (nested MStatfs and
//   MMonCommand), MRoute (nested MStatfsReply and MMonCommandAck, and none),
//   MTimeCheck2, MMonScrub, MMonGlobalID, MMonUsedPendingKeys,
//   MMonHealthChecks and MLogAck (with and without a channel), with empty
//   and nonempty blobs, quorums, metadata, values, skews and latencies.
// - Requests a client, OSD, MDS or MGR sends an accepting MON, encoded with
//   the Go service masks: MAuth, MMonGetMap, MMonGetOSDMap, MMonSubscribe,
//   MMonCommand, MCommand, MStatfs (with and without a data pool), MPoolOp,
//   MGetPoolStats, MLog, MGetConfig, MMonGetVersion, MNVMeofGwBeacon (legacy
//   and enhanced), MMDSLoadTargets, MRemoveSnaps, MMDSBeacon, MMgrBeacon,
//   MMonMgrReport, MOSDBeacon, MOSDPGTemp and MOSDMarkMeDown.
// - Replies and pushes a MON sends them: MAuthReply, MMonSubscribeAck,
//   MMonCommandAck, MCommandReply, MStatfsReply, MPoolOpReply,
//   MGetPoolStatsReply, MLog, MConfig, MMonGetVersionReply, MMonMap,
//   MOSDMap, MMDSMap, MFSMap, MFSMapUser, MMgrMap, MServiceMap, MMgrDigest,
//   MNVMeofGwMap and MRemoveSnaps. The nested structure a consumer supplies
//   for each is written beside the message.
// - For each admitted message whose compat is below its head, the head
//   front under a header naming the oldest version of the compat range,
//   with whether the native decoder admits it.
// All keys are synthetic constants; none belongs to a cluster.
#include "native_features.h"
#include "auth/Crypto.h"
#include "common/LogEntry.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "mds/FSMap.h"
#include "mds/FSMapUser.h"
#include "mds/MDSMap.h"
#include "messages/MAuth.h"
#include "messages/MAuthReply.h"
#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MConfig.h"
#include "messages/MFSMap.h"
#include "messages/MFSMapUser.h"
#include "messages/MForward.h"
#include "messages/MGetConfig.h"
#include "messages/MGetPoolStats.h"
#include "messages/MGetPoolStatsReply.h"
#include "messages/MLog.h"
#include "messages/MLogAck.h"
#include "messages/MMDSBeacon.h"
#include "messages/MMDSLoadTargets.h"
#include "messages/MMDSMap.h"
#include "messages/MMgrBeacon.h"
#include "messages/MMgrDigest.h"
#include "messages/MMgrMap.h"
#include "messages/MMonCommand.h"
#include "messages/MMonCommandAck.h"
#include "messages/MMonElection.h"
#include "messages/MMonGetMap.h"
#include "messages/MMonGetOSDMap.h"
#include "messages/MMonGetVersion.h"
#include "messages/MMonGetVersionReply.h"
#include "messages/MMonGlobalID.h"
#include "messages/MMonHealthChecks.h"
#include "messages/MMonJoin.h"
#include "messages/MMonMap.h"
#include "messages/MMonMgrReport.h"
#include "messages/MMonPaxos.h"
#include "messages/MMonPing.h"
#include "messages/MMonProbe.h"
#include "messages/MMonScrub.h"
#include "messages/MMonSubscribe.h"
#include "messages/MMonSubscribeAck.h"
#include "messages/MMonSync.h"
#include "messages/MMonUsedPendingKeys.h"
#include "messages/MNVMeofGwBeacon.h"
#include "messages/MNVMeofGwMap.h"
#include "messages/MOSDBeacon.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDMarkMeDown.h"
#include "messages/MOSDPGTemp.h"
#include "messages/MPoolOp.h"
#include "messages/MPoolOpReply.h"
#include "messages/MRemoveSnaps.h"
#include "messages/MRoute.h"
#include "messages/MServiceMap.h"
#include "messages/MStatfs.h"
#include "messages/MStatfsReply.h"
#include "messages/MTimeCheck2.h"
#include "mgr/ServiceMap.h"
#include "mon/MgrMap.h"
#include "mon/MonCap.h"
#include "mon/MonMap.h"
#include "mon/NVMeofGwMap.h"
#include "msg/async/frames_v2.h"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
CephContext* context = nullptr;
const char* fsid_text = "00112233-4455-6677-8899-aabbccddeeff";
// Go session masks: MonPeerFeatures, MonClientPeerFeatures,
// MonOSDPeerFeatures, MonMDSPeerFeatures and MonMgrPeerFeatures.
const uint64_t peer_features = native_policy::MonPeerFeatures;
const uint64_t client_features = native_policy::MonClientPeerFeatures;
const uint64_t osd_features = native_policy::MonOSDPeerFeatures;
const uint64_t mds_features = native_policy::MonMDSPeerFeatures;
const uint64_t mgr_features = native_policy::MonMgrPeerFeatures;

void require(bool condition, const std::string& reason) {
  if (!condition) throw std::runtime_error(reason);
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
entity_addrvec_t addrs(int port) {
  entity_addrvec_t v;
  entity_addr_t a2, a1;
  require(a2.parse(("v2:192.0.2.50:" + std::to_string(port) + "/0").c_str()), "v2 address parse");
  require(a1.parse(("v1:192.0.2.50:" + std::to_string(port + 1) + "/0").c_str()), "v1 address parse");
  v.v.push_back(a2);
  v.v.push_back(a1);
  return v;
}
ceph::buffer::list blob(const std::string& s) {
  ceph::buffer::list bl;
  bl.append(s);
  return bl;
}
EntityName entity(const std::string& s) {
  EntityName n;
  require(n.from_str(s), "entity parse");
  return n;
}

std::filesystem::path root;

void header_file(const std::string& name, const ceph_msg_header& h, const ceph_msg_footer& footer, Message* message,
                 unsigned version) {
  ceph_msg_header2 h2{};
  h2.seq = h.seq; h2.tid = h.tid; h2.type = h.type;
  h2.priority = h.priority; h2.version = version; h2.data_off = h.data_off;
  h2.ack_seq = 3; h2.flags = footer.flags;
  h2.compat_version = h.compat_version; h2.reserved = h.reserved;
  auto frame = ceph::msgr::v2::MessageFrame::Encode(
      h2, message->get_payload(), message->get_middle(), message->get_data());
  write(root / (name + ".header.bin"),
        std::string(reinterpret_cast<const char*>(&frame.header()), sizeof(frame.header())));
}

// emit writes the msgr2.1 header, front, middle and data of message as
// native Message::encode produced them for features.
std::string emit(const std::string& name, Message* message, uint64_t features, unsigned type, unsigned version,
                 unsigned compat) {
  require(message->empty_payload(), "producer must start with an empty payload: " + name);
  message->set_seq(1);
  if (message->get_priority() == 0) message->set_priority(CEPH_MSG_PRIO_DEFAULT);
  message->encode(features, MSG_CRC_ALL, true);
  const auto& h = message->get_header();
  // The driver compares the envelope with its expected inventory and
  // reports every difference at once.
  if (h.type != type || h.version != version || h.compat_version != compat)
    std::cout << "ENVELOPE " << name << " " << h.type << " " << h.version << "/" << h.compat_version << "\n";
  header_file(name, h, message->get_footer(), message, h.version);
  write(root / (name + ".front.bin"), message->get_payload().to_str());
  write(root / (name + ".middle.bin"), message->get_middle().to_str());
  write(root / (name + ".data.bin"), message->get_data().to_str());
  std::cout << name << " type=" << type << " v=" << version << " compat=" << compat
            << " front=" << uint32_t(h.front_len) << " data=" << uint32_t(h.data_len) << "\n";
  return message->get_payload().to_str();
}

template<class T>
boost::intrusive_ptr<T> redecode(const Message& source, unsigned version = 0) {
  auto decoded = ceph::make_message<T>();
  ceph_msg_header h = source.get_header();
  if (version) h.version = version;
  decoded->set_header(h);
  ceph::buffer::list front, data;
  front.append(source.get_payload().to_str());
  data.append(source.get_data().to_str());
  decoded->set_payload(front);
  decoded->set_data(data);
  decoded->decode_payload();
  return decoded;
}

void structure(const std::string& name, const ceph::buffer::list& bl) {
  write(root / (name + ".structure.bin"), bl.to_str());
}

// older writes the head front of source under a header naming version, the
// oldest in its compat range, and records whether the native decoder of
// that version admits it.
template<class T>
void older(const std::string& name, Message* source, unsigned version) {
  bool admitted = true;
  try {
    redecode<T>(*source, version);
  } catch (const ceph::buffer::error&) {
    admitted = false;
  }
  header_file(name + "-older", source->get_header(), source->get_footer(), source, version);
  write(root / (name + "-older.front.bin"), source->get_payload().to_str());
  write(root / (name + "-older.native"), admitted ? "admitted" : "refused");
  std::cout << name << "-older v=" << version << " native " << (admitted ? "admitted" : "refused") << "\n";
}

ref_t<MStatfs> statfs_request() {
  auto m = ceph::make_message<MStatfs>(fsid(), 31, std::optional<int64_t>(3), 17);
  m->set_src(entity_name_t::CLIENT(4242));
  return m;
}
ref_t<MMonCommand> command_request() {
  auto m = ceph::make_message<MMonCommand>(fsid());
  m->cmd = {"{\"prefix\": \"status\", \"format\": \"json\"}"};
  m->set_tid(32);
  m->set_data(blob("input"));
  m->set_src(entity_name_t::CLIENT(4242));
  return m;
}

void quorum_messages() {
  const uuid_d f = fsid();
  ceph::buffer::list monmap;
  {
    MonMap mm;
    mm.fsid = f;
    mm.epoch = 3;
    // MonMap::add stamps the wall clock. Replay the original fixture input.
    mm.add("a", addrs(3300)).time_added =
        ceph::real_clock::from_time_t(1796594553) + std::chrono::nanoseconds(966616711);
    mm.encode(monmap, peer_features);
  }
  // MMonProbe: every op, empty and nonempty quorum and monmap.
  for (int op : {MMonProbe::OP_PROBE, MMonProbe::OP_REPLY, MMonProbe::OP_SLURP, MMonProbe::OP_SLURP_LATEST,
                 MMonProbe::OP_DATA, MMonProbe::OP_MISSING_FEATURES}) {
    auto m = ceph::make_message<MMonProbe>(f, op, "b", op == MMonProbe::OP_REPLY, ceph_release_t::tentacle);
    if (op == MMonProbe::OP_REPLY) {
      m->quorum = {0, 2};
      m->monmap_bl = monmap;
      m->paxos_first_version = 10;
      m->paxos_last_version = 20;
      m->leader = 0;
    }
    if (op == MMonProbe::OP_MISSING_FEATURES) m->required_features = 0x0401020002040000ULL;
    const std::string name = "probe-" + std::to_string(op);
    emit(name, m.get(), peer_features, MSG_MON_PROBE, 8, 5);
    auto d = redecode<MMonProbe>(*m);
    require(d->op == op && d->name == "b" && d->quorum == m->quorum && d->monmap_bl.contents_equal(m->monmap_bl) &&
            d->paxos_last_version == m->paxos_last_version && d->required_features == m->required_features &&
            d->mon_release == ceph_release_t::tentacle && d->leader == m->leader, "probe redecode");
    if (op == MMonProbe::OP_REPLY) older<MMonProbe>("probe", m.get(), 5);
  }
  // MMonSync: every op.
  for (uint32_t op : {MMonSync::OP_GET_COOKIE_FULL, MMonSync::OP_GET_COOKIE_RECENT, MMonSync::OP_COOKIE,
                      MMonSync::OP_GET_CHUNK, MMonSync::OP_CHUNK, MMonSync::OP_LAST_CHUNK, MMonSync::OP_NO_COOKIE}) {
    auto m = ceph::make_message<MMonSync>(op, op == MMonSync::OP_GET_COOKIE_FULL ? 0 : 0x1122334455667788ULL);
    m->last_committed = 40 + op;
    if (op == MMonSync::OP_CHUNK || op == MMonSync::OP_LAST_CHUNK) {
      m->last_key = {"paxos", "41"};
      m->chunk_bl = blob(op == MMonSync::OP_CHUNK ? std::string("chunk\0bytes", 11) : std::string());
    }
    if (op == MMonSync::OP_GET_COOKIE_RECENT) {
      m->reply_to.name = entity_name_t::MON(1);
      m->reply_to.addr = addrs(3310).v[0];
    }
    const std::string name = "sync-" + std::to_string(op);
    emit(name, m.get(), peer_features, MSG_MON_SYNC, 2, 2);
    auto d = redecode<MMonSync>(*m);
    require(d->op == op && d->cookie == m->cookie && d->last_committed == m->last_committed &&
            d->last_key == m->last_key && d->chunk_bl.contents_equal(m->chunk_bl) && d->reply_to == m->reply_to,
            "sync redecode");
  }
  // MMonElection: every op.
  for (int op : {MMonElection::OP_PROPOSE, MMonElection::OP_ACK, MMonElection::OP_NAK, MMonElection::OP_VICTORY}) {
    auto m = ceph::make_message<MMonElection>();
    m->fsid = f;
    m->op = op;
    m->epoch = 7 + op;
    m->monmap_bl = op == MMonElection::OP_PROPOSE ? ceph::buffer::list() : monmap;
    if (op == MMonElection::OP_VICTORY) m->quorum = {0, 1, 2};
    m->quorum_features = op == MMonElection::OP_ACK ? 0x3f01cfbffffdffffULL : 0;
    m->mon_features = mon_feature_t(op == MMonElection::OP_NAK ? 0 : 0xfffULL);
    m->sharing_bl = op == MMonElection::OP_ACK ? blob("sharing") : ceph::buffer::list();
    m->scoring_bl = op == MMonElection::OP_PROPOSE ? blob("scores") : ceph::buffer::list();
    if (op == MMonElection::OP_ACK) m->metadata = {{"arch", "x86_64"}, {"hostname", "go-mon"}};
    m->mon_release = ceph_release_t::tentacle;
    m->strategy = op == MMonElection::OP_NAK ? 3 : 1;
    const std::string name = "election-" + std::to_string(op);
    emit(name, m.get(), peer_features, MSG_MON_ELECTION, 9, 5);
    auto d = redecode<MMonElection>(*m);
    require(d->op == op && d->epoch == m->epoch && d->quorum == m->quorum && d->quorum_features == m->quorum_features &&
            d->mon_features == m->mon_features && d->metadata == m->metadata && d->strategy == m->strategy &&
            d->sharing_bl.contents_equal(m->sharing_bl) && d->scoring_bl.contents_equal(m->scoring_bl) &&
            d->mon_release == ceph_release_t::tentacle, "election redecode");
    if (op == MMonElection::OP_ACK) older<MMonElection>("election", m.get(), 5);
  }
  // MMonPing: plain ping, padded reply.
  for (const auto& [name, op, min] : std::vector<std::tuple<std::string, uint8_t, uint32_t>>{
           {"ping-plain", MMonPing::PING, 0}, {"ping-reply-padded", MMonPing::PING_REPLY, 96}}) {
    auto m = ceph::make_message<MMonPing>(op, utime_t(1700000000, 123456789), blob(min ? "tracker" : ""), min);
    emit(name, m.get(), peer_features, MSG_MON_PING, 1, 1);
    auto d = redecode<MMonPing>(*m);
    require(d->op == op && d->stamp == m->stamp && d->tracker_bl.contents_equal(m->tracker_bl) &&
            // The decoder reports the padding plus the bytes before it.
            d->min_message_size == (min ? min : 1 + 8 + 4 + m->tracker_bl.length()), "ping redecode");
  }
  // MMonPaxos: every op.
  for (int op : {MMonPaxos::OP_COLLECT, MMonPaxos::OP_LAST, MMonPaxos::OP_BEGIN, MMonPaxos::OP_ACCEPT,
                 MMonPaxos::OP_COMMIT, MMonPaxos::OP_LEASE, MMonPaxos::OP_LEASE_ACK}) {
    auto m = ceph::make_message<MMonPaxos>(9, op, utime_t(1700000001, 5));
    m->first_committed = 100;
    m->last_committed = 120 + op;
    m->pn_from = 300;
    m->pn = 400 + op;
    m->uncommitted_pn = op == MMonPaxos::OP_LAST ? 399 : 0;
    m->lease_timestamp = utime_t(1700000005, 6);
    if (op == MMonPaxos::OP_LAST || op == MMonPaxos::OP_BEGIN || op == MMonPaxos::OP_COMMIT) {
      m->values[121] = blob("value-121");
      m->values[122] = ceph::buffer::list();
    }
    if (op == MMonPaxos::OP_LAST) {
      m->latest_version = 122;
      m->latest_value = blob("latest");
    }
    if (op == MMonPaxos::OP_LEASE_ACK) m->feature_map = blob("features");
    const std::string name = "paxos-" + std::to_string(op);
    emit(name, m.get(), peer_features, MSG_MON_PAXOS, 4, 3);
    auto d = redecode<MMonPaxos>(*m);
    require(d->op == op && d->pn == m->pn && d->values.size() == m->values.size() && d->sent_timestamp == m->sent_timestamp &&
            d->latest_value.contents_equal(m->latest_value) && d->feature_map.contents_equal(m->feature_map),
            "paxos redecode");
    if (op == MMonPaxos::OP_BEGIN) older<MMonPaxos>("paxos", m.get(), 3);
  }
  // MMonJoin with and without a CRUSH location.
  for (bool loc : {false, true}) {
    uuid_d copy = f;
    auto m = loc ? ceph::make_message<MMonJoin>(copy, "d", addrs(3320), std::map<std::string, std::string>{{"host", "h"}, {"rack", "r"}}, true)
                 : ceph::make_message<MMonJoin>(copy, "d", addrs(3320));
    m->version = 55;
    const std::string name = loc ? "join-location" : "join";
    emit(name, m.get(), peer_features, MSG_MON_JOIN, 3, 2);
    auto d = redecode<MMonJoin>(*m);
    require(d->name == "d" && d->addrs == addrs(3320) && d->crush_loc == m->crush_loc && d->force_loc == m->force_loc &&
            d->version == 55, "join redecode");
    if (loc) older<MMonJoin>("join", m.get(), 2);
  }
  // MForward of MStatfs and MMonCommand.
  for (const std::string kind : {"statfs", "command"}) {
    ref_t<PaxosServiceMessage> inner = kind == "statfs" ? ref_t<PaxosServiceMessage>(statfs_request())
                                                         : ref_t<PaxosServiceMessage>(command_request());
    MonCap caps;
    require(caps.parse("allow r", nullptr), "caps parse");
    auto m = ceph::make_message<MForward>(77, inner.get(), client_features, caps);
    m->client_addrs = addrs(40000);
    m->client_socket_addr = addrs(40000).v[0];
    m->entity_name = entity("client.admin");
    const std::string name = "forward-" + kind;
    emit(name, m.get(), peer_features, MSG_FORWARD, 4, 4);
    auto d = redecode<MForward>(*m);
    auto nested = d->claim_message();
    require(d->tid == 77 && d->client_type == CEPH_ENTITY_TYPE_CLIENT && d->client_addrs == m->client_addrs &&
            d->con_features == client_features && d->entity_name == m->entity_name && nested &&
            nested->get_type() == inner->get_type() && nested->get_tid() == inner->get_tid(), "forward redecode");
    nested->put();
  }
  // MRoute of MStatfsReply, MMonCommandAck, and none.
  for (const std::string kind : {"statfs", "command", "none"}) {
    Message* inner = nullptr;
    uuid_d copy = f;
    if (kind == "statfs") {
      auto r = ceph::make_message<MStatfsReply>(copy, 31, 18);
      r->h.st.kb = 1000; r->h.st.kb_used = 10; r->h.st.kb_avail = 990; r->h.st.num_objects = 3;
      inner = r.detach();
    } else if (kind == "command") {
      auto r = ceph::make_message<MMonCommandAck>(std::vector<std::string>{"{\"prefix\": \"status\"}"}, 0, std::string("ok"), 19);
      r->set_tid(32);
      r->set_data(blob("output"));
      inner = r.detach();
    }
    auto m = ceph::make_message<MRoute>(78, inner);
    m->send_osdmap_first = kind == "statfs" ? 5 : 0;
    const std::string name = "route-" + kind;
    emit(name, m.get(), peer_features, MSG_ROUTE, 3, 3);
    auto d = redecode<MRoute>(*m);
    require(d->session_mon_tid == 78 && d->send_osdmap_first == m->send_osdmap_first && (d->msg != nullptr) == (inner != nullptr) &&
            (!inner || (d->msg->get_type() == inner->get_type() && d->msg->get_tid() == inner->get_tid())), "route redecode");
  }
  // MTimeCheck2: every op.
  for (int op : {MTimeCheck2::OP_PING, MTimeCheck2::OP_PONG, MTimeCheck2::OP_REPORT}) {
    auto m = ceph::make_message<MTimeCheck2>(op);
    m->epoch = 9;
    m->round = 4 + op;
    m->timestamp = utime_t(1700000010, 250);
    if (op == MTimeCheck2::OP_REPORT) {
      m->skews = {{0, 0.0}, {1, -0.0125}, {2, 0.5}};
      m->latencies = {{0, 0.0}, {1, 0.00025}, {2, 1.5}};
    }
    const std::string name = "timecheck-" + std::to_string(op);
    emit(name, m.get(), peer_features, MSG_TIMECHECK2, 1, 1);
    auto d = redecode<MTimeCheck2>(*m);
    require(d->op == op && d->round == m->round && d->timestamp == m->timestamp && d->skews == m->skews &&
            d->latencies == m->latencies, "timecheck redecode");
  }
  // MMonScrub: both ops.
  for (auto op : {MMonScrub::OP_SCRUB, MMonScrub::OP_RESULT}) {
    auto m = ceph::make_message<MMonScrub>(op, 120, op == MMonScrub::OP_SCRUB ? 100 : -1);
    m->key = {"osdmap", "full_5"};
    if (op == MMonScrub::OP_RESULT) {
      m->result.prefix_crc = {{"monmap", 0x11223344}, {"osdmap", 0xdeadbeef}};
      m->result.prefix_keys = {{"monmap", 4}, {"osdmap", 30}};
    }
    const std::string name = "scrub-" + std::to_string(int(op));
    emit(name, m.get(), peer_features, MSG_MON_SCRUB, 2, 2);
    auto d = redecode<MMonScrub>(*m);
    require(d->op == op && d->version == 120 && d->num_keys == m->num_keys && d->key == m->key &&
            !(d->result != m->result), "scrub redecode");
  }
  {
    auto m = ceph::make_message<MMonGlobalID>();
    m->old_max_id = 14096;
    m->version = 60;
    emit("global-id", m.get(), peer_features, MSG_MON_GLOBAL_ID, 1, 1);
    auto d = redecode<MMonGlobalID>(*m);
    require(d->old_max_id == 14096 && d->version == 60, "global id redecode");
  }
  {
    auto m = ceph::make_message<MMonUsedPendingKeys>();
    ceph::buffer::ptr secret(16);
    for (unsigned i = 0; i < 16; ++i) secret[i] = char(0x40 + i);
    m->used_pending_keys[entity("osd.3")] = CryptoKey(CEPH_CRYPTO_AES, utime_t(1700000020, 7), secret);
    m->used_pending_keys[entity("client.admin")] = CryptoKey(CEPH_CRYPTO_AES, utime_t(1700000021, 8), secret);
    emit("used-pending-keys", m.get(), peer_features, MSG_MON_USED_PENDING_KEYS, 1, 1);
    auto d = redecode<MMonUsedPendingKeys>(*m);
    require(d->used_pending_keys.size() == 2, "used pending keys redecode");
  }
  for (bool empty : {true, false}) {
    health_check_map_t checks;
    if (!empty) {
      auto& c = checks.add("MON_CLOCK_SKEW", HEALTH_WARN, "clock skew detected on mon.b", 1);
      c.detail.push_back("mon.b clock skew 0.5s > max 0.05s");
    }
    auto m = ceph::make_message<MMonHealthChecks>(checks);
    m->version = 61;
    const std::string name = empty ? "health-checks-empty" : "health-checks";
    emit(name, m.get(), peer_features, MSG_MON_HEALTH_CHECKS, 1, 1);
    auto d = redecode<MMonHealthChecks>(*m);
    require(d->health_checks.checks.size() == checks.checks.size(), "health checks redecode");
    ceph::buffer::list bl;
    encode(checks, bl);
    structure(name, bl);
  }
  for (bool channel : {false, true}) {
    uuid_d copy = f;
    auto m = ceph::make_message<MLogAck>(copy, 88);
    if (channel) m->channel = "cluster";
    const std::string name = channel ? "log-ack-channel" : "log-ack";
    emit(name, m.get(), peer_features, MSG_LOGACK, 1, 1);
    auto d = redecode<MLogAck>(*m);
    require(d->last == 88 && d->channel == m->channel, "log ack redecode");
  }
}

void service_requests() {
  const uuid_d f = fsid();
  {
    auto m = ceph::make_message<MAuth>();
    m->protocol = CEPH_AUTH_CEPHX;
    m->auth_payload = blob(std::string("\x01\x00" "cephx-request", 15));
    m->monmap_epoch = 3;
    emit("auth", m.get(), client_features, CEPH_MSG_AUTH, 1, 1);
    auto d = redecode<MAuth>(*m);
    require(d->protocol == CEPH_AUTH_CEPHX && d->auth_payload.contents_equal(m->auth_payload) && d->monmap_epoch == 3,
            "auth redecode");
  }
  {
    auto m = ceph::make_message<MMonGetMap>();
    emit("get-map", m.get(), client_features, CEPH_MSG_MON_GET_MAP, 1, 1);
    redecode<MMonGetMap>(*m);
  }
  {
    auto m = ceph::make_message<MMonGetOSDMap>();
    m->request_full(10, 12);
    m->request_inc(13, 20);
    emit("get-osdmap", m.get(), client_features, CEPH_MSG_MON_GET_OSDMAP, 1, 1);
    auto d = redecode<MMonGetOSDMap>(*m);
    require(d->get_full_first() == 10 && d->get_full_last() == 12 && d->get_inc_first() == 13 &&
            d->get_inc_last() == 20, "get osdmap redecode");
  }
  {
    auto m = ceph::make_message<MMonSubscribe>();
    m->sub_want("osdmap", 41, 0);
    m->sub_want("monmap", 4, CEPH_SUBSCRIBE_ONETIME);
    m->sub_want("mdsmap.1", 0, 0);
    m->hostname = "go-client";
    emit("subscribe", m.get(), client_features, CEPH_MSG_MON_SUBSCRIBE, 3, 1);
    auto d = redecode<MMonSubscribe>(*m);
    require(d->what.size() == 3 && d->hostname == "go-client", "subscribe redecode");
    older<MMonSubscribe>("subscribe", m.get(), 1);
  }
  {
    auto m = command_request();
    emit("mon-command", m.get(), client_features, MSG_MON_COMMAND, 1, 1);
    auto d = redecode<MMonCommand>(*m);
    require(d->cmd == m->cmd && d->fsid == f && d->get_data().contents_equal(m->get_data()), "mon command redecode");
  }
  {
    auto m = ceph::make_message<MCommand>(f);
    m->cmd = {"{\"prefix\": \"version\"}"};
    m->set_tid(33);
    m->set_data(blob("in"));
    emit("command", m.get(), client_features, MSG_COMMAND, 1, 1);
    auto d = redecode<MCommand>(*m);
    require(d->cmd == m->cmd && d->fsid == f && d->get_data().contents_equal(m->get_data()), "command redecode");
  }
  for (bool pool : {true, false}) {
    auto m = pool ? statfs_request() : ceph::make_message<MStatfs>(f, 34, std::optional<int64_t>(), 0);
    const std::string name = pool ? "statfs-pool" : "statfs";
    emit(name, m.get(), client_features, CEPH_MSG_STATFS, 2, 1);
    auto d = redecode<MStatfs>(*m);
    require(d->data_pool == m->data_pool && d->get_tid() == m->get_tid(), "statfs redecode");
    if (pool) older<MStatfs>("statfs", m.get(), 1);
  }
  {
    uuid_d copy = f;
    std::string pool = "rbd";
    auto m = ceph::make_message<MPoolOp>(copy, 35, 3, pool, POOL_OP_CREATE_SNAP, 21);
    m->snapid = 7;
    m->crush_rule = 1;
    emit("pool-op", m.get(), client_features, CEPH_MSG_POOLOP, 4, 2);
    auto d = redecode<MPoolOp>(*m);
    require(d->pool == 3 && d->name == "rbd" && d->op == POOL_OP_CREATE_SNAP && d->snapid == snapid_t(7) &&
            d->crush_rule == 1, "pool op redecode");
    older<MPoolOp>("pool-op", m.get(), 2);
  }
  {
    std::vector<std::string> pools{"rbd", ".mgr"};
    auto m = ceph::make_message<MGetPoolStats>(f, 36, pools, 22);
    emit("get-pool-stats", m.get(), client_features, MSG_GETPOOLSTATS, 1, 1);
    auto d = redecode<MGetPoolStats>(*m);
    require(d->pools == pools, "get pool stats redecode");
  }
  {
    std::deque<LogEntry> entries;
    LogEntry e;
    e.name = entity("osd.3");
    e.rank = entity_name_t::OSD(3);
    e.addrs = addrs(6800);
    e.stamp = utime_t(1700000030, 9);
    e.seq = 5;
    e.prio = CLOG_WARN;
    e.msg = "slow request";
    e.channel = "cluster";
    entries.push_back(e);
    auto m = ceph::make_message<MLog>(f, std::move(entries));
    emit("log", m.get(), osd_features, MSG_LOG, 1, 1);
    auto d = redecode<MLog>(*m);
    require(d->entries.size() == 1 && d->entries[0].msg == "slow request" && d->entries[0].seq == 5, "log redecode");
  }
  {
    auto m = ceph::make_message<MGetConfig>(entity("osd.3"), "go-host");
    m->device_class = "ssd";
    emit("get-config", m.get(), client_features, MSG_GET_CONFIG, 1, 1);
    auto d = redecode<MGetConfig>(*m);
    require(d->name == entity("osd.3") && d->host == "go-host" && d->device_class == "ssd", "get config redecode");
  }
  {
    auto m = ceph::make_message<MMonGetVersion>();
    m->handle = 37;
    m->what = "osdmap";
    emit("get-version", m.get(), client_features, CEPH_MSG_MON_GET_VERSION, 1, 1);
    auto d = redecode<MMonGetVersion>(*m);
    require(d->handle == 37 && d->what == "osdmap", "get version redecode");
  }
  for (bool enhanced : {false, true}) {
    BeaconSubsystems subsystems;
    auto m = enhanced
        ? ceph::make_message<MNVMeofGwBeacon>("gw-a", "nvme", "grp", subsystems, gw_availability_t::GW_AVAILABLE, 30, 4, 9, 1)
        : ceph::make_message<MNVMeofGwBeacon>("gw-a", "nvme", "grp", subsystems, gw_availability_t::GW_AVAILABLE, 30, 4);
    const std::string name = enhanced ? "nvmeof-beacon-enhanced" : "nvmeof-beacon";
    const unsigned v = enhanced ? 2 : 1;
    emit(name, m.get(), client_features, MSG_MNVMEOF_GW_BEACON, v, v);
    auto d = redecode<MNVMeofGwBeacon>(*m);
    require(d->get_gw_id() == "gw-a" && d->get_gw_pool() == "nvme" && d->get_gw_group() == "grp", "nvmeof beacon redecode");
  }
  {
    std::set<mds_rank_t> targets{1, 2};
    auto m = ceph::make_message<MMDSLoadTargets>(mds_gid_t(4300), targets);
    emit("mds-load-targets", m.get(), mds_features, MSG_MDS_OFFLOAD_TARGETS, 1, 1);
    auto d = redecode<MMDSLoadTargets>(*m);
    require(d->global_id == mds_gid_t(4300) && d->targets == targets, "load targets redecode");
  }
  {
    std::map<int, std::vector<snapid_t>> snaps{{3, {snapid_t(4), snapid_t(5)}}, {4, {}}};
    const auto want = snaps;  // the constructor swaps snaps away
    auto m = ceph::make_message<MRemoveSnaps>(snaps);
    emit("remove-snaps", m.get(), mds_features, MSG_REMOVE_SNAPS, 1, 1);
    auto d = redecode<MRemoveSnaps>(*m);
    require(d->snaps.size() == want.size() && d->snaps[3] == want.at(3) && d->snaps[4].empty(), "remove snaps redecode");
  }
  {
    auto m = ceph::make_message<MMDSBeacon>(f, mds_gid_t(4300), "a", 50, MDSMap::STATE_STANDBY, 6, mds_features);
    emit("mds-beacon", m.get(), mds_features, MSG_MDS_BEACON, 8, 6);
    auto d = redecode<MMDSBeacon>(*m);
    require(d->get_global_id() == mds_gid_t(4300) && d->get_name() == "a" && d->get_seq() == 6, "mds beacon redecode");
    older<MMDSBeacon>("mds-beacon", m.get(), 6);
  }
  {
    auto m = ceph::make_message<MMgrBeacon>(
        fsid(), 4242, "reporter", addrs(6810), true, std::vector<MgrMap::ModuleInfo>{},
        std::map<std::string,std::string>{{"zone", "a"}},
        std::multimap<std::string,entity_addrvec_t>{}, 0x35);
    m->version = 71;
    m->set_services({{"dashboard", "https://example.org/"}});
    emit("mgr-beacon", m.get(), mgr_features, MSG_MGR_BEACON, 11, 8);
    auto d = redecode<MMgrBeacon>(*m);
    require(d->get_gid() == 4242 && d->get_mgr_features() == 0x35 && d->version == 71, "mgr beacon redecode");
    older<MMgrBeacon>("mgr-beacon", m.get(), 8);
  }
  {
    auto m = ceph::make_message<MMonMgrReport>();
    m->gid = 4343;
    m->progress_events["rebuild"] = ProgressEvent{"copying", 0.25f, true};
    m->health_checks.add("REPORT_WARN", HEALTH_WARN, "sample", 3);
    emit("mon-mgr-report", m.get(), mgr_features, MSG_MON_MGR_REPORT, 3, 1);
    auto d = redecode<MMonMgrReport>(*m);
    require(d->gid == 4343 && d->progress_events.size() == 1, "mgr report redecode");
    older<MMonMgrReport>("mon-mgr-report", m.get(), 1);
  }
  {
    auto m = ceph::make_message<MOSDBeacon>(44, 40, utime_t(1700000040, 11), 600);
    m->pgs = {pg_t(1, 2)};
    emit("osd-beacon", m.get(), osd_features, MSG_OSD_BEACON, 3, 1);
    auto d = redecode<MOSDBeacon>(*m);
    require(d->pgs == m->pgs && d->min_last_epoch_clean == 40, "osd beacon redecode");
    older<MOSDBeacon>("osd-beacon", m.get(), 1);
  }
  {
    auto m = ceph::make_message<MOSDPGTemp>(45);
    m->pg_temp[pg_t(1, 2)] = {3, 4};
    emit("osd-pg-temp", m.get(), osd_features, MSG_OSD_PGTEMP, 2, 1);
    auto d = redecode<MOSDPGTemp>(*m);
    require(d->pg_temp == m->pg_temp, "pg temp redecode");
    older<MOSDPGTemp>("osd-pg-temp", m.get(), 1);
  }
  {
    auto m = ceph::make_message<MOSDMarkMeDown>(f, 7, addrs(6800), 45, true, false);
    emit("osd-mark-me-down", m.get(), osd_features, MSG_OSD_MARK_ME_DOWN, 4, 3);
    auto d = redecode<MOSDMarkMeDown>(*m);
    require(d->target_osd == 7 && d->request_ack, "mark me down redecode");
    older<MOSDMarkMeDown>("osd-mark-me-down", m.get(), 3);
  }
}

void service_replies() {
  const uuid_d f = fsid();
  {
    ceph::buffer::list result = blob("cephx-reply");
    auto m = ceph::make_message<MAuthReply>(CEPH_AUTH_CEPHX, &result, -13, 4242, "denied");
    emit("auth-reply", m.get(), client_features, CEPH_MSG_AUTH_REPLY, 1, 1);
    auto d = redecode<MAuthReply>(*m);
    require(d->protocol == CEPH_AUTH_CEPHX && d->result == -13 && d->global_id == 4242 && d->result_msg == "denied",
            "auth reply redecode");
  }
  {
    uuid_d copy = f;
    auto m = ceph::make_message<MMonSubscribeAck>(copy, 300);
    emit("subscribe-ack", m.get(), client_features, CEPH_MSG_MON_SUBSCRIBE_ACK, 1, 1);
    auto d = redecode<MMonSubscribeAck>(*m);
    require(d->interval == 300 && d->fsid == f, "subscribe ack redecode");
  }
  {
    auto m = ceph::make_message<MMonCommandAck>(std::vector<std::string>{"{\"prefix\": \"status\"}"}, -22, std::string("bad"), 23);
    m->set_tid(32);
    m->set_data(blob("output"));
    emit("mon-command-ack", m.get(), client_features, MSG_MON_COMMAND_ACK, 1, 1);
    auto d = redecode<MMonCommandAck>(*m);
    require(d->r == -22 && d->rs == "bad" && d->get_data().contents_equal(m->get_data()), "mon command ack redecode");
  }
  {
    auto m = ceph::make_message<MCommandReply>(-2, "missing");
    m->set_tid(33);
    m->set_data(blob("out"));
    emit("command-reply", m.get(), client_features, MSG_COMMAND_REPLY, 1, 1);
    auto d = redecode<MCommandReply>(*m);
    require(d->r == -2 && d->rs == "missing", "command reply redecode");
  }
  {
    uuid_d copy = f;
    auto m = ceph::make_message<MStatfsReply>(copy, 34, 24);
    m->h.st.kb = 1000; m->h.st.kb_used = 10; m->h.st.kb_avail = 990; m->h.st.num_objects = 3;
    emit("statfs-reply", m.get(), client_features, CEPH_MSG_STATFS_REPLY, 1, 1);
    auto d = redecode<MStatfsReply>(*m);
    require(d->h.st.kb == 1000 && d->h.version == 24, "statfs reply redecode");
  }
  for (bool data : {false, true}) {
    uuid_d copy = f;
    ceph::buffer::list response = blob("snap");
    auto m = data ? ceph::make_message<MPoolOpReply>(copy, 35, 0, 25, 26, &response)
                  : ceph::make_message<MPoolOpReply>(copy, 35, -17, 25, 26);
    const std::string name = data ? "pool-op-reply-data" : "pool-op-reply";
    emit(name, m.get(), client_features, CEPH_MSG_POOLOP_REPLY, 1, 1);
    auto d = redecode<MPoolOpReply>(*m);
    require(d->replyCode == m->replyCode && d->epoch == 25 && d->response_data.contents_equal(m->response_data),
            "pool op reply redecode");
  }
  {
    uuid_d copy = f;
    auto m = ceph::make_message<MGetPoolStatsReply>(copy, 36, 27);
    pool_stat_t s;
    s.stats.sum.num_bytes = 4096;
    s.stats.sum.num_objects = 2;
    s.log_size = 1;
    s.up = 3;
    s.acting = 3;
    m->pool_stats["rbd"] = s;
    m->per_pool = true;
    emit("get-pool-stats-reply", m.get(), client_features, MSG_GETPOOLSTATSREPLY, 2, 1);
    auto d = redecode<MGetPoolStatsReply>(*m);
    require(d->pool_stats.size() == 1 && d->per_pool, "pool stats reply redecode");
    ceph::buffer::list bl;
    encode(m->pool_stats, bl, client_features);
    structure("get-pool-stats-reply", bl);
  }
  {
    std::deque<LogEntry> entries;
    LogEntry e;
    e.name = entity("mon.a");
    e.rank = entity_name_t::MON(0);
    e.addrs = addrs(3300);
    e.stamp = utime_t(1700000031, 10);
    e.seq = 6;
    e.prio = CLOG_INFO;
    e.msg = "mon.a calling monitor election";
    e.channel = "cluster";
    entries.push_back(e);
    auto m = ceph::make_message<MLog>(f, std::move(entries));
    emit("log-push", m.get(), client_features, MSG_LOG, 1, 1);
    redecode<MLog>(*m);
  }
  {
    auto m = ceph::make_message<MConfig>(std::map<std::string, std::string, std::less<>>{{"debug_ms", "1"}, {"osd_pool_default_size", "1"}});
    emit("config", m.get(), client_features, MSG_CONFIG, 1, 1);
    auto d = redecode<MConfig>(*m);
    require(d->config.size() == 2, "config redecode");
  }
  {
    auto m = ceph::make_message<MMonGetVersionReply>();
    m->handle = 37;
    m->version = 45;
    m->oldest_version = 1;
    emit("get-version-reply", m.get(), client_features, CEPH_MSG_MON_GET_VERSION_REPLY, 2, 2);
    auto d = redecode<MMonGetVersionReply>(*m);
    require(d->handle == 37 && d->version == 45 && d->oldest_version == 1, "get version reply redecode");
  }
  {
    MonMap mm;
    mm.fsid = f;
    mm.epoch = 3;
    // MonMap::add stamps the wall clock. Replay the original fixture input.
    mm.add("a", addrs(3300)).time_added =
        ceph::real_clock::from_time_t(1796594553) + std::chrono::nanoseconds(974497381);
    ceph::buffer::list bl;
    mm.encode(bl, client_features);
    ceph::buffer::list monmap_copy = bl;  // the constructor moves its argument
    auto m = ceph::make_message<MMonMap>(monmap_copy);
    emit("monmap", m.get(), client_features, CEPH_MSG_MON_MAP, 1, 1);
    auto d = redecode<MMonMap>(*m);
    require(d->monmapbl.contents_equal(bl), "monmap redecode");
    structure("monmap", bl);
  }
  {
    auto m = ceph::make_message<MOSDMap>(f, osd_features);
    m->maps[41] = blob("full-osdmap-41");
    m->incremental_maps[42] = blob("incremental-42");
    m->cluster_osdmap_trim_lower_bound = 30;
    m->newest_map = 42;
    emit("osdmap", m.get(), osd_features, CEPH_MSG_OSD_MAP, 4, 3);
    auto d = redecode<MOSDMap>(*m);
    require(d->maps.size() == 1 && d->incremental_maps.size() == 1 && d->newest_map == 42, "osdmap redecode");
  }
  {
    MDSMap mm;
    mm.inc_epoch();
    mm.inc_epoch();
    ceph::buffer::list bl;
    mm.encode(bl, mds_features);
    auto m = ceph::make_message<MMDSMap>();
    m->fsid = f;
    m->epoch = 2;
    m->encoded = bl;
    m->map_fs_name = "cephfs";
    emit("mdsmap", m.get(), mds_features, CEPH_MSG_MDS_MAP, 2, 1);
    auto d = redecode<MMDSMap>(*m);
    require(d->epoch == 2 && d->encoded.contents_equal(bl) && d->map_fs_name == "cephfs", "mdsmap redecode");
    structure("mdsmap", bl);
  }
  {
    FSMap fm;
    fm.inc_epoch();
    auto m = ceph::make_message<MFSMap>(f, fm);
    emit("fsmap", m.get(), mgr_features, CEPH_MSG_FS_MAP, 1, 1);
    auto d = redecode<MFSMap>(*m);
    require(d->get_epoch() == 1, "fsmap redecode");
    ceph::buffer::list bl;
    fm.encode(bl, mgr_features);
    structure("fsmap", bl);
  }
  {
    FSMapUser fu;
    fu.epoch = 5;
    auto m = ceph::make_message<MFSMapUser>(f, fu);
    emit("fsmap-user", m.get(), client_features, CEPH_MSG_FS_MAP_USER, 1, 1);
    auto d = redecode<MFSMapUser>(*m);
    require(d->get_epoch() == 5, "fsmap user redecode");
    ceph::buffer::list bl;
    fu.encode(bl, client_features);
    structure("fsmap-user", bl);
  }
  {
    MgrMap mm;
    mm.epoch = 8;
    auto m = ceph::make_message<MMgrMap>(mm);
    emit("mgrmap", m.get(), mgr_features, MSG_MGR_MAP, 1, 1);
    auto d = redecode<MMgrMap>(*m);
    require(d->get_map().epoch == 8, "mgrmap redecode");
    ceph::buffer::list bl;
    mm.encode(bl, mgr_features);
    structure("mgrmap", bl);
  }
  {
    auto m = ceph::make_message<MServiceMap>();
    m->service_map.epoch = 9;
    emit("servicemap", m.get(), mgr_features, MSG_SERVICE_MAP, 1, 1);
    auto d = redecode<MServiceMap>(*m);
    require(d->service_map.epoch == 9, "servicemap redecode");
    ceph::buffer::list bl;
    m->service_map.encode(bl, mgr_features);
    structure("servicemap", bl);
  }
  {
    auto m = ceph::make_message<MMgrDigest>();
    m->mon_status_json = blob("{\"quorum\":[0]}");
    m->health_json = blob("{\"status\":\"HEALTH_OK\"}");
    emit("mgr-digest", m.get(), mgr_features, MSG_MGR_DIGEST, 1, 1);
    auto d = redecode<MMgrDigest>(*m);
    require(d->mon_status_json.contents_equal(m->mon_status_json) && d->health_json.contents_equal(m->health_json),
            "mgr digest redecode");
  }
  {
    // NVMeofGwMap::to_gmap lives in the MON library, not ceph-common: the
    // message is filled by its own native decoder from its natively encoded
    // fields, then its payload is cleared so Message::encode runs
    // encode_payload.
    using ceph::encode;
    ceph::buffer::list fields;
    encode(int(1), fields);
    encode(epoch_t(10), fields);
    encode(std::map<NvmeGroupKey, NvmeGwMonClientStates>(), fields, client_features);
    auto m = ceph::make_message<MNVMeofGwMap>();
    m->set_payload(fields);
    m->decode_payload();
    m->clear_payload();
    emit("nvmeof-map", m.get(), client_features, MSG_MNVMEOF_GW_MAP, 1, 1);
    auto d = redecode<MNVMeofGwMap>(*m);
    require(d->get_gwmap_epoch() == 10 && d->get_map().empty(), "nvmeof map redecode");
  }
  {
    std::map<int, std::vector<snapid_t>> snaps{{3, {snapid_t(6)}}};
    auto m = ceph::make_message<MRemoveSnaps>(snaps);
    emit("remove-snaps-push", m.get(), osd_features, MSG_REMOVE_SNAPS, 1, 1);
    redecode<MRemoveSnaps>(*m);
  }
}
}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: mon_service_native_encoder OUTPUT_DIR");
    root = argv[1];
    require(std::filesystem::create_directory(root), "output directory must be fresh");
    CephInitParameters parameters(CEPH_ENTITY_TYPE_MON);
    context = common_preinit(parameters, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
    context->_conf.apply_changes(nullptr);
    common_init_finish(context);
    quorum_messages();
    service_requests();
    service_replies();
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
