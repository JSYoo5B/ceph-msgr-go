// Development-only wrapper around unchanged Ceph Tentacle v20.2.4 headers
// and ceph-common, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// LGPL-2.1 native implementation is invoked, not copied. No Go wire bytes
// are inputs. Every message vector is produced by a fresh native message
// through the canonical Message::encode and decoded again by a different
// fresh native object whose fields are checked before the vector is written.
//
// Vectors for the OSD role's public session (internal/osdrole, client
// operation traffic at an accepting OSD), encoded for the Go public-session
// mask or, for the older forms, for a mask without their selecting bit:
// - client to OSD: MOSDOp 9/3 (replicated, three operations with input and
//   output, snap context and mtime), 9/3 to an erasure-coded shard with an
//   explicit osd_reqid_t and a retry attempt, 8/3 (no SERVER_SQUID), and
//   7/3 and 6/3 (no RESEND_ON_SPLIT, no NEW_OSDOP_ENCODING), which the Go
//   role refuses; MOSDBackoff ACK_BLOCK; MCommand.
// - OSD to client: MOSDOpReply 8/2 (success with output, ENOENT, and a
//   redirect), MOSDBackoff BLOCK and UNBLOCK, MWatchNotify NOTIFY,
//   NOTIFY_COMPLETE and DISCONNECT, MCommandReply and MOSDMap 4/3.
// All values are synthetic constants; none belongs to a cluster.
#include "native_features.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MWatchNotify.h"
#include "msg/async/frames_v2.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
CephContext* context = nullptr;
const char* fsid_text = "00112233-4455-6677-8899-aabbccddeeff";
// Go session.OSDPublicFeatures: the OSD-role public session mask.
const uint64_t public_features = native_policy::OSDPublicFeatures;
const uint64_t all_features = CEPH_FEATURES_ALL;

void require(bool condition, const char* reason) {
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
ceph::buffer::list bytes(const std::string& s) {
  ceph::buffer::list bl;
  bl.append(s);
  return bl;
}

// emit encodes message for features, checks its envelope and writes the
// msgr2 message header, the front and the data segment.
void emit(const std::filesystem::path& root, const std::string& name, Message* message, uint64_t features,
          unsigned type, unsigned version, unsigned compat, uint64_t tid) {
  require(message->empty_payload(), "producer must start with an empty payload");
  message->set_seq(1);
  message->set_tid(tid);
  message->set_priority(CEPH_MSG_PRIO_DEFAULT);
  message->encode(features, MSG_CRC_ALL, true);
  const auto& h = message->get_header();
  const auto& footer = message->get_footer();
  require(h.type == type && h.version == version && h.compat_version == compat && h.middle_len == 0,
          ("native envelope differs: " + name).c_str());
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
  write(root / (name + ".data.bin"), message->get_data().to_str());
  std::cout << name << " type=" << type << " v=" << version << " compat=" << compat
            << " front=" << uint32_t(h.front_len) << " data=" << uint32_t(h.data_len) << "\n";
}

template<class T>
boost::intrusive_ptr<T> redecode(const Message& source) {
  auto decoded = ceph::make_message<T>();
  decoded->set_header(source.get_header());
  ceph::buffer::list front = source.get_payload(), data = source.get_data();
  decoded->set_payload(front);
  decoded->set_data(data);
  decoded->decode_payload();
  return decoded;
}

hobject_t object(const std::string& name, const std::string& key, uint32_t hash, int64_t pool, const std::string& ns) {
  return hobject_t(object_t(name), key, CEPH_NOSNAP, hash, pool, ns);
}

boost::intrusive_ptr<MOSDOp> replicated_op() {
  spg_t pgid(pg_t(0x15, 5), shard_id_t::NO_SHARD);
  auto m = ceph::make_message<MOSDOp>(7, 0x1122, object("go-obj", "", 0x8c3d2115, 5, "ns"), pgid, 77,
                                      CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_READ | CEPH_OSD_FLAG_ONDISK |
                                      CEPH_OSD_FLAG_RETURNVEC, all_features);
  // As the Objecter does: the payload rides in the operation's indata, so
  // payload_len names it (MOSDOp::write would leave payload_len 0).
  OSDOp put;
  put.op.op = CEPH_OSD_OP_WRITE;
  put.op.extent.offset = 4096;
  put.op.extent.length = 5;
  put.indata = bytes("hello");
  m->ops.push_back(put);
  m->read(0, 16);
  m->stat();
  m->set_mtime(utime_t(1700000000, 123456789));
  m->set_snap_seq(3);
  m->set_snaps({snapid_t(3), snapid_t(2)});
  m->set_retry_attempt(0);
  return m;
}

void check_replicated(const MOSDOp& d, int version, uint64_t encoded) {
  require(d.get_header().version == version && d.get_spg() == spg_t(pg_t(0x15, 5), shard_id_t::NO_SHARD), "op pg");
  require(d.get_hobj().get_hash() == 0x8c3d2115 && d.get_map_epoch() == 77 && d.get_client_inc() == 7, "op identity");
  require(d.get_oid().name == "go-obj" && d.get_object_locator().nspace == "ns" && d.ops.size() == 3, "op object");
  require(d.ops[0].op.op == CEPH_OSD_OP_WRITE && d.ops[0].indata.to_str() == "hello" && d.ops[1].op.op == CEPH_OSD_OP_READ &&
          d.ops[2].op.op == CEPH_OSD_OP_STAT, "op vector");
  require(d.get_snap_seq() == 3 && d.get_snaps().size() == 2, "op snap context");
  require(d.get_retry_attempt() == 0, "op retry");
  // MOSDOp::encode_payload's features parameter shadows the member, so the
  // field carries the features the message was encoded for.
  require(d.get_features() == encoded, "op features");
}

void client_traffic(const std::filesystem::path& root) {
  const uuid_d f = fsid();
  {
    auto m = replicated_op();
    emit(root, "op-v9", m.get(), public_features, CEPH_MSG_OSD_OP, 9, 3, 0x1122);
    auto d = redecode<MOSDOp>(*m);
    d->finish_decode();
    check_replicated(*d, 9, public_features);
    require(d->get_reqid() == osd_reqid_t(entity_name_t(), 7, 0x1122), "op reqid");
  }
  {
    auto m = replicated_op();
    emit(root, "op-v8", m.get(), public_features & ~(1ULL << 49), CEPH_MSG_OSD_OP, 8, 3, 0x1122);
    auto d = redecode<MOSDOp>(*m);
    d->finish_decode();
    check_replicated(*d, 8, public_features & ~(1ULL << 49));
  }
  {
    auto m = replicated_op();
    emit(root, "op-v7", m.get(), public_features & ~(1ULL << 21), CEPH_MSG_OSD_OP, 7, 3, 0x1122);
    auto d = redecode<MOSDOp>(*m);
    d->finish_decode();
    require(d->ops.size() == 3, "op v7");
  }
  {
    auto m = replicated_op();
    emit(root, "op-v6", m.get(), public_features & ~(1ULL << 56), CEPH_MSG_OSD_OP, 6, 3, 0x1122);
    auto d = redecode<MOSDOp>(*m);
    require(d->ops.size() == 3, "op v6");
  }
  {
    spg_t pgid(pg_t(0x3, 6), shard_id_t(2));
    auto m = ceph::make_message<MOSDOp>(9, 0x2233, object("ec-obj", "lockey", 0x0fa1b2c3, 6, ""), pgid, 90,
                                        CEPH_OSD_FLAG_READ | CEPH_OSD_FLAG_RETRY, all_features);
    m->read(8192, 4096);
    m->set_reqid(osd_reqid_t(entity_name_t::OSD(3), 4, 0x77));
    m->set_retry_attempt(2);
    m->set_snapid(snapid_t(CEPH_NOSNAP));
    emit(root, "op-v9-shard", m.get(), public_features, CEPH_MSG_OSD_OP, 9, 3, 0x2233);
    auto d = redecode<MOSDOp>(*m);
    d->finish_decode();
    require(d->get_spg() == pgid && d->get_reqid() == osd_reqid_t(entity_name_t::OSD(3), 4, 0x77) &&
            d->get_retry_attempt() == 2 && d->get_object_locator().key == "lockey", "shard op");
  }
  {
    auto req = replicated_op();
    req->encode(public_features, MSG_CRC_ALL, true);
    auto m = ceph::make_message<MOSDOpReply>(req.get(), 0, 78, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, false);
    m->set_op_returns({{0, {}}, {0, bytes("0123456789abcdef")}, {0, bytes(std::string(16, '\x5a'))}});
    m->set_reply_versions(eversion_t(78, 1234), 1234);
    emit(root, "reply-v8", m.get(), public_features, CEPH_MSG_OSD_OPREPLY, 8, 2, 0x1122);
    auto d = redecode<MOSDOpReply>(*m);
    std::vector<OSDOp> ops;
    d->claim_ops(ops);
    require(d->get_result() == 0 && d->get_replay_version() == eversion_t(78, 1234) && d->get_user_version() == 1234 &&
            ops.size() == 3 && ops[1].outdata.to_str() == "0123456789abcdef" && d->get_map_epoch() == 78, "reply redecode");
  }
  {
    auto req = replicated_op();
    req->set_retry_attempt(2);
    req->encode(public_features, MSG_CRC_ALL, true);
    auto m = ceph::make_message<MOSDOpReply>(req.get(), -ENOENT, 79, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, true);
    m->set_op_returns({{-ENOENT, {}}, {0, {}}, {0, {}}});
    m->set_enoent_reply_versions(eversion_t(70, 1200), 1200);
    emit(root, "reply-v8-enoent", m.get(), public_features, CEPH_MSG_OSD_OPREPLY, 8, 2, 0x1122);
    auto d = redecode<MOSDOpReply>(*m);
    require(d->get_result() == -ENOENT && d->get_retry_attempt() == 2, "enoent redecode");
  }
  {
    auto req = replicated_op();
    req->encode(public_features, MSG_CRC_ALL, true);
    auto m = ceph::make_message<MOSDOpReply>(req.get(), 0, 80, CEPH_OSD_FLAG_ACK, true);
    m->set_redirect(request_redirect_t(object_locator_t(9, "ns2"), "other-obj"));
    emit(root, "reply-v8-redirect", m.get(), public_features, CEPH_MSG_OSD_OPREPLY, 8, 2, 0x1122);
    auto d = redecode<MOSDOpReply>(*m);
    object_locator_t loc;
    std::string obj;
    d->get_redirect().combine_with_locator(loc, obj);
    require(d->is_redirect_reply() && loc.pool == 9 && loc.nspace == "ns2" && obj == "other-obj", "redirect redecode");
  }
  spg_t backoff_pg(pg_t(0x15, 5), shard_id_t::NO_SHARD);
  hobject_t begin = object("a", "", 0x00000015, 5, "ns"), end = object("z", "", 0x80000015, 5, "ns");
  for (auto [name, op] : std::vector<std::pair<std::string, uint8_t>>{
           {"backoff-block", CEPH_OSD_BACKOFF_OP_BLOCK}, {"backoff-ack", CEPH_OSD_BACKOFF_OP_ACK_BLOCK},
           {"backoff-unblock", CEPH_OSD_BACKOFF_OP_UNBLOCK}}) {
    auto m = ceph::make_message<MOSDBackoff>(backoff_pg, 77, op, 0x3344, begin, end);
    emit(root, name, m.get(), public_features, CEPH_MSG_OSD_BACKOFF, 1, 1, 0);
    auto d = redecode<MOSDBackoff>(*m);
    require(d->op == op && d->id == 0x3344 && d->begin == begin && d->end == end && d->pgid == backoff_pg, "backoff redecode");
  }
  {
    auto m = ceph::make_message<MWatchNotify>(0xc00c1e, 1234, 0x9001, CEPH_WATCH_EVENT_NOTIFY, bytes("ping"), 4123);
    emit(root, "watch-notify", m.get(), public_features, CEPH_MSG_WATCH_NOTIFY, 3, 1, 0);
    auto d = redecode<MWatchNotify>(*m);
    require(d->opcode == CEPH_WATCH_EVENT_NOTIFY && d->bl.to_str() == "ping" && d->notifier_gid == 4123, "notify redecode");
  }
  {
    auto m = ceph::make_message<MWatchNotify>(0xc00c1e, 1234, 0x9001, CEPH_WATCH_EVENT_NOTIFY_COMPLETE, ceph::buffer::list(), 4123);
    m->return_code = -ETIMEDOUT;
    std::map<std::pair<uint64_t, uint64_t>, ceph::buffer::list> replies;
    replies[{4123, 0xc00c1e}] = bytes("pong");
    replies[{4124, 7}] = ceph::buffer::list();
    std::vector<std::pair<uint64_t, uint64_t>> missed{{4200, 9}};
    ceph::buffer::list data;
    encode(replies, data);
    encode(missed, data);
    m->set_data(data);
    emit(root, "watch-complete", m.get(), public_features, CEPH_MSG_WATCH_NOTIFY, 3, 1, 0);
    auto d = redecode<MWatchNotify>(*m);
    require(d->opcode == CEPH_WATCH_EVENT_NOTIFY_COMPLETE && d->return_code == -ETIMEDOUT, "complete redecode");
  }
  {
    auto m = ceph::make_message<MWatchNotify>(0xc00c1e, 0, 0, CEPH_WATCH_EVENT_DISCONNECT, ceph::buffer::list(), 0);
    emit(root, "watch-disconnect", m.get(), public_features, CEPH_MSG_WATCH_NOTIFY, 3, 1, 0);
    auto d = redecode<MWatchNotify>(*m);
    require(d->opcode == CEPH_WATCH_EVENT_DISCONNECT, "disconnect redecode");
  }
  {
    auto m = ceph::make_message<MCommand>(f);
    m->cmd = {"{\"prefix\": \"version\"}"};
    m->set_data(bytes("in"));
    emit(root, "command", m.get(), public_features, MSG_COMMAND, 1, 1, 0x55);
    auto d = redecode<MCommand>(*m);
    require(d->fsid == f && d->cmd.size() == 1 && d->get_data().to_str() == "in", "command redecode");
  }
  {
    auto m = ceph::make_message<MCommandReply>(-EACCES, "permission denied");
    m->set_data(bytes("out"));
    emit(root, "command-reply", m.get(), public_features, MSG_COMMAND_REPLY, 1, 1, 0x55);
    auto d = redecode<MCommandReply>(*m);
    require(d->r == -EACCES && d->rs == "permission denied", "command reply redecode");
  }
  {
    auto m = ceph::make_message<MOSDMap>(f, all_features);
    m->incremental_maps[79] = bytes("incremental-79");
    m->maps[80] = bytes("full-map-80");
    m->cluster_osdmap_trim_lower_bound = 60;
    m->newest_map = 80;
    emit(root, "osdmap", m.get(), all_features, CEPH_MSG_OSD_MAP, 4, 3, 0);
    auto d = redecode<MOSDMap>(*m);
    require(d->fsid == f && d->get_first() == 79 && d->get_last() == 80 && d->newest_map == 80 &&
            d->cluster_osdmap_trim_lower_bound == 60, "map redecode");
  }
}
}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: osd_role_peer_native_encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    require(std::filesystem::create_directory(root), "output directory must be fresh");
    CephInitParameters parameters(CEPH_ENTITY_TYPE_OSD);
    context = common_preinit(parameters, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
    context->_conf.apply_changes(nullptr);
    common_init_finish(context);
    client_traffic(root);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
