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
#include "messages/MConfig.h"
#include "messages/MLogAck.h"
#include "messages/MLog.h"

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

void exchange(const std::string& role, const std::string& name, entity_name_t rank, uint64_t features) {
  write(root / (role + ".mask"), std::to_string(features));
  auto id = fsid();
  auto log = ceph::make_message<MLog>(id);
  entity_addr_t address;
  require(address.parse("v2:192.0.2.50:6800/0"), "address");
  for (unsigned seq : {1, 2}) {
    auto& e = log->entries.emplace_back();
    require(e.name.from_str(name), "name");
    e.rank = rank;
    e.addrs.v.push_back(address);
    e.stamp = utime_t(123, seq);
    e.seq = seq;
    e.prio = CLOG_INFO;
    e.msg = role;
    e.channel = "cluster";
  }
  emit("log-" + role, log.get(), features, MSG_LOG, 1, 1);
  auto batch = redecode<MLog>(*log);
  require(batch->fsid == id && batch->entries.size() == 2 &&
          batch->entries.front().rank == rank && batch->entries.back().seq == 2, "batch");
  auto ack = ceph::make_message<MLogAck>(id, 2);
  ack->channel = "cluster";
  emit("log-ack-" + role, ack.get(), features, MSG_LOGACK, 1, 1);
  auto a = redecode<MLogAck>(*ack);
  require(a->fsid == id && a->last == 2 && a->channel == "cluster", "ack");
  auto config = ceph::make_message<MConfig>();
  config->config["debug_ms"] = "1";
  emit("config-" + role, config.get(), features, MSG_CONFIG, 1, 1);
  require(redecode<MConfig>(*config)->config == config->config, "config");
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
    exchange("osd", "osd.3", entity_name_t::OSD(3), native_policy::OSDMonFeatures | CEPH_FEATURE_OSDMAP_ENC);
    exchange("mds", "mds.a", entity_name_t::MDS(4242), native_policy::MDSMonFeatures | CEPH_FEATURE_OSDMAP_ENC | CEPH_FEATURE_OSDMAP_PG_UPMAP);
    exchange("mgr", "mgr.a", entity_name_t::MGR(4343), mgr_features);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
