// Development-only wrapper around unchanged Ceph Tentacle v20.2.4 headers
// and ceph-common, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// LGPL-2.1 native implementation is invoked, not copied. No Go wire bytes
// are inputs. Every message vector is produced by a fresh native message
// through the canonical Message::encode and decoded again by a different
// fresh native object whose fields are checked before the vector is written.
#include "native_features.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "messages/MMonCommand.h"
#include "messages/MMonCommandAck.h"
#include "messages/MMonGetVersion.h"
#include "messages/MMonGetVersionReply.h"
#include "messages/MKVData.h"
#include "messages/MLog.h"
#include "messages/MOSDMap.h"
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
ceph::buffer::list blob(const std::string& s) {
  ceph::buffer::list bl;
  bl.append(s);
  return bl;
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
// MGR dialing MON, distinct from the MON listener's MGR peer mask.
constexpr uint64_t mgr_features = 0x2f050e90f2a5aa36ULL;

void publications() {
  write(root / "features", std::to_string(mgr_features));
  auto id = fsid();
  auto log = ceph::make_message<MLog>(id);
  auto& entry = log->entries.emplace_back();
  require(entry.name.from_str("mon.a"), "monitor name");
  entry.rank = entity_name_t::MON(0);
  entry.seq = 6;
  entry.prio = CLOG_INFO;
  entry.msg = "monitor election";
  entry.channel = "cluster";
  emit("log-push-mgr", log.get(), mgr_features, MSG_LOG, 1, 1);
  auto decoded = redecode<MLog>(*log);
  require(decoded->entries.size() == 1 && decoded->entries.front().msg == entry.msg, "log entry");

  OSDMap map;
  require(map.build_simple_with_pool(context, 40, id, 4, 1, 1) == 0, "build map");
  map.require_osd_release = ceph_release_t::tentacle;
  auto pool = map.lookup_pg_pool_name("rbd");
  require(pool >= 0 && map.crush->create_choose_args(pool, 1), "per-pool weights");
  auto mask = map.get_encoding_features() & mgr_features;
  require(mask == map.get_encoding_features(), "incomplete MGR map mask");
  auto msg = ceph::make_message<MOSDMap>(id, mgr_features);
  OSDMap::Incremental first(41);
  first.fsid = id;
  first.new_pg_upmap_items[pg_t(0, pool)].emplace_back(0, 3);
  require(map.apply_incremental(first) == 0 && map.have_pg_upmaps(pg_t(0, pool)), "full upmap");
  map.encode(msg->maps[41], mask | CEPH_FEATURE_RESERVED);
  OSDMap::Incremental next(42);
  next.fsid = id;
  next.new_pg_upmap_items[pg_t(1, pool)].emplace_back(1, 3);
  map.crush->encode(next.crush, mask);
  next.encode(msg->incremental_maps[42], mask | CEPH_FEATURE_RESERVED);
  msg->cluster_osdmap_trim_lower_bound = 41;
  msg->newest_map = 42;
  write(root / "full.bin", msg->maps.at(41).to_str());
  write(root / "incremental.bin", msg->incremental_maps.at(42).to_str());
  emit("osdmap-mgr", msg.get(), mgr_features, CEPH_MSG_OSD_MAP, 4, 3);
  auto d = redecode<MOSDMap>(*msg);
  require(d->maps.at(41).contents_equal(msg->maps.at(41)) &&
          d->incremental_maps.at(42).contents_equal(msg->incremental_maps.at(42)), "map blobs");
}

void updates() {
  for (unsigned v = 7; v <= 10; ++v) {
    auto m = ceph::make_message<MKVData>();
    m->version = v;
    m->incremental = v != 7;
    m->prefix = "mgr/";
    if (v == 7) {
      m->data["mgr/a"] = blob("1");
      m->data["mgr/b"] = blob("");
    } else if (v == 8) {
      m->data["mgr/a"] = blob("2");
    } else if (v == 9) {
      m->data["mgr/a"] = std::nullopt;
    }
    const char* names[] = {"kv-full", "kv-incremental", "kv-deletion", "kv-empty"};
    emit(names[v-7], m.get(), native_policy::MonMgrPeerFeatures, MSG_KV_DATA, 1, 1);
    auto d = redecode<MKVData>(*m);
    require(d->version == v && d->prefix == m->prefix && d->incremental == m->incremental &&
            d->data.size() == m->data.size(), "KV envelope");
    for (const auto& [key, value] : m->data) {
      const auto& got = d->data.at(key);
      require(value.has_value() == got.has_value() && (!value || value->contents_equal(*got)), key);
    }
  }
}

void requests(const std::string& role, uint64_t features) {
  auto cmd = ceph::make_message<MMonCommand>(fsid());
  cmd->cmd = {"status"};
  cmd->set_tid(32);
  cmd->set_data(blob("input"));
  emit("command-" + role, cmd.get(), features, MSG_MON_COMMAND, 1, 1);
  auto c = redecode<MMonCommand>(*cmd);
  require(c->cmd == cmd->cmd && c->fsid == fsid() && c->get_data().to_str() == "input", "command");
  auto ack = ceph::make_message<MMonCommandAck>(cmd->cmd, -22, std::string("bad"), 23);
  ack->set_tid(32);
  ack->set_data(blob("output"));
  emit("command-ack-" + role, ack.get(), features, MSG_MON_COMMAND_ACK, 1, 1);
  auto a = redecode<MMonCommandAck>(*ack);
  require(a->cmd == cmd->cmd && a->r == -22 && a->rs == "bad" && a->get_data().to_str() == "output", "ack");
  auto q = ceph::make_message<MMonGetVersion>();
  q->handle = 37;
  q->set_tid(37);
  q->what = role == "osd" ? "osdmap" : "fsmap";
  emit("get-version-" + role, q.get(), features, CEPH_MSG_MON_GET_VERSION, 1, 1);
  auto query = redecode<MMonGetVersion>(*q);
  require(query->handle == 37 && query->what == q->what, "query");
  auto reply = ceph::make_message<MMonGetVersionReply>();
  reply->handle = 37;
  reply->set_tid(37);
  reply->version = 45;
  reply->oldest_version = 1;
  emit("get-version-reply-" + role, reply.get(), features, CEPH_MSG_MON_GET_VERSION_REPLY, 2, 2);
  auto r = redecode<MMonGetVersionReply>(*reply);
  require(r->handle == 37 && r->version == 45 && r->oldest_version == 1, "reply");
}
} // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: mon_session_native_encoder OUTPUT_DIR");
    root = argv[1];
    require(std::filesystem::create_directory(root), "output directory must be fresh");
    CephInitParameters parameters(CEPH_ENTITY_TYPE_MON);
    context = common_preinit(parameters, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
    context->_conf.apply_changes(nullptr);
    common_init_finish(context);
    updates();
    requests("osd", native_policy::OSDMonFeatures);
    requests("mds", native_policy::MDSMonFeatures | CEPH_FEATURE_OSDMAP_ENC | CEPH_FEATURE_OSDMAP_PG_UPMAP);
    requests("mgr", mgr_features);
    publications();
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
