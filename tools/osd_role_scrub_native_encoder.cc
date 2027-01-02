// Development oracle for the selected SDK. Retained vectors used v20.2.4 commit
// 7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1.
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "messages/MOSDScrubReserve.h"
#include "messages/MOSDRepScrub.h"
#include "messages/MOSDRepScrubMap.h"
#include "msg/async/frames_v2.h"
#include <filesystem>
#include <fstream>
#include <stdexcept>

namespace {
void write_file(const std::filesystem::path& file, const std::string& bytes) {
  std::ofstream out(file, std::ios::binary);
  out.exceptions(std::ios::badbit | std::ios::failbit);
  out.write(bytes.data(), bytes.size());
  out.close();
}

template<class T>
void emit(const std::filesystem::path& root, const std::string& name, T& message) {
  message.set_seq(1);
  if (!message.get_priority()) message.set_priority(CEPH_MSG_PRIO_DEFAULT);
  message.encode(CEPH_FEATURES_ALL, MSG_CRC_ALL, true);
  const auto& h = message.get_header();
  ceph_msg_header2 header{};
  header.seq = h.seq;
  header.ack_seq = 3;
  header.type = h.type;
  header.tid = h.tid;
  header.priority = h.priority;
  header.version = h.version;
  header.compat_version = h.compat_version;
  header.flags = message.get_footer().flags;
  auto front = message.get_payload();
  auto middle = message.get_middle();
  auto data = message.get_data();
  auto frame = ceph::msgr::v2::MessageFrame::Encode(header, front, middle, data);
  auto copy = ceph::make_message<T>();
  copy->set_header(h);
  front = message.get_payload();
  data = message.get_data();
  copy->set_payload(front);
  copy->set_data(data);
  copy->decode_payload();
  if (copy->get_spg() != message.get_spg() ||
      copy->get_map_epoch() != message.get_map_epoch() || h.middle_len)
    throw std::runtime_error(name);
  write_file(root / (name + ".header"), std::string(
      reinterpret_cast<const char*>(&frame.header()), sizeof(frame.header())));
  write_file(root / (name + ".front"), message.get_payload().to_str());
  write_file(root / (name + ".data"), message.get_data().to_str());
}
}

int main(int argc, char** argv) {
  if (argc != 2 || !std::filesystem::create_directory(argv[1])) return 1;
  CephInitParameters params(CEPH_ENTITY_TYPE_OSD);
  auto context = common_preinit(params, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  context->_conf.apply_changes(nullptr);
  common_init_finish(context);
  const spg_t pg(pg_t(3, 6), shard_id_t(2));
  const pg_shard_t sender(7, shard_id_t(1));
  using R = MOSDScrubReserve;
  for (auto op : {R::REQUEST, R::GRANT, R::RELEASE, R::REJECT}) {
    auto m = ceph::make_message<R>(pg, 51, op, sender, op == R::GRANT ? 0u : 0xabcdef01u);
    m->wait_for_resources = op == R::REQUEST;
    emit(argv[1], "reserve" + std::to_string(op), *m);
  }
  hobject_t start(object_t("first"), "key", CEPH_NOSNAP, 9, 6, "space");
  hobject_t end(object_t("last"), "", CEPH_NOSNAP, 11, 6, "");
  auto request = ceph::make_message<MOSDRepScrub>(
      pg, eversion_t(48, 36), 51, 49, start, end, true, true, -17, true);
  request->scrub_from = eversion_t(41, 21);
  emit(argv[1], "chunk", *request);
  auto shallow = ceph::make_message<MOSDRepScrub>(
      pg, eversion_t(48, 36), 51, 49, start, end, false, true, -17, false);
  shallow->scrub_from = eversion_t(41, 21);
  emit(argv[1], "shallow", *shallow);
  for (bool preempted : {false, true}) {
    auto reply = ceph::make_message<MOSDRepScrubMap>(pg, 49, sender);
    reply->preempted = preempted;
    ceph::buffer::list data;
    ScrubMap map;
    map.encode(data);
    reply->set_data(data);
    emit(argv[1], preempted ? "preempted" : "map", *reply);
  }
}
