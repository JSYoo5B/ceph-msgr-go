// Development oracle using Ceph v20.2.4, commit
// 7f793731f1b39eb4f465e960113d2363c311b964, LGPL-2.1.
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPull.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDPGScan.h"
#include "messages/MOSDPGBackfill.h"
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
  const hobject_t obj(object_t("partial"), "", CEPH_NOSNAP, 9, 6, "");
  auto init = [&](auto& m) {
    m.pgid = pg;
    m.from = sender;
    m.map_epoch = 51;
    m.min_epoch = 49;
  };
  auto push = ceph::make_message<MOSDPGPush>();
  init(*push);
  push->set_cost(300);
  auto& part = push->pushes.emplace_back();
  part.soid = obj;
  part.version = eversion_t(41, 24);
  part.data.append("ab", 2);
  part.data_included.insert(500, 2);
  part.omap_entries["a"].append("v", 1);
  part.recovery_info.soid = obj;
  part.recovery_info.version = part.version;
  part.recovery_info.size = 1026;
  part.recovery_info.copy_subset.insert(0, 1026);
  part.before_progress.first = true;
  part.after_progress.first = false;
  part.after_progress.data_recovered_to = 1024;
  part.after_progress.omap_recovered_to = "b";
  emit(argv[1], "push", *push);
  auto pull = ceph::make_message<MOSDPGPull>();
  init(*pull);
  PullOp request;
  request.soid = obj;
  request.recovery_info = part.recovery_info;
  request.recovery_progress = part.after_progress;
  pull->set_pulls({request});
  emit(argv[1], "pull", *pull);
  auto reply = ceph::make_message<MOSDPGPushReply>();
  init(*reply);
  reply->replies.emplace_back().soid = obj;
  emit(argv[1], "reply", *reply);
  for (unsigned op : {1, 2}) {
    auto scan = ceph::make_message<MOSDPGScan>();
    scan->op = op;
    scan->pgid = pg;
    scan->from = sender;
    scan->map_epoch = 51;
    scan->query_epoch = 49;
    scan->begin = obj;
    scan->end = hobject_t::get_max();
    if (op == 2) {
      ceph::buffer::list digest;
      using ceph::encode;
      encode(uint32_t(0), digest);
      scan->set_data(digest);
    }
    emit(argv[1], "scan" + std::to_string(op), *scan);
  }
  for (unsigned op : {2, 3, 4}) {
    auto backfill = ceph::make_message<MOSDPGBackfill>();
    backfill->op = op;
    backfill->pgid = pg;
    backfill->map_epoch = 51;
    backfill->query_epoch = 49;
    backfill->last_backfill = obj;
    emit(argv[1], "backfill" + std::to_string(op), *backfill);
  }
}
