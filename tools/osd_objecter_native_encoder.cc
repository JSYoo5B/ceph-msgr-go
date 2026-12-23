// Development-only wrapper around unchanged Ceph Tentacle v20.2.4 headers
// and ceph-common, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// LGPL-2.1 native implementation is invoked, not copied. No Go wire bytes
// are inputs. Each request is produced by a fresh native MOSDOp through the
// canonical Message::encode, and decoded again by a different fresh native
// object whose fields are checked before publication. The other vectors
// are object_copy_data_t outputs and MOSDMap envelopes.
//
// OSD objecter and cluster masks from the role's negotiated policy.
#include "messages/MOSDMap.h"
#include "native_features.h"
#include "include/ceph_features.h"
#include "messages/MOSDOp.h"
#include "msg/async/frames_v2.h"
#include "osdc/Objecter.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <set>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
// The unbound objecter offers a different policy than the cluster listener.
constexpr uint64_t objecter_mask = 0x2a00041850809336ULL;
constexpr int incarnation = 7;
constexpr int64_t pool = 2;
constexpr uint32_t hash = 0x1234abcd;

void require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}
void write(const std::filesystem::path& path, const ceph::buffer::list& value) {
  std::ofstream out(path, std::ios::binary);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  const std::string bytes = value.to_str();
  out.write(bytes.data(), bytes.size());
}
ceph::buffer::list value(const std::string& bytes) {
  ceph::buffer::list result;
  result.append(bytes);
  return result;
}

std::vector<OSDOp> operations(ObjectOperation&& operation) {
  std::vector<OSDOp> result(operation.ops.begin(), operation.ops.end());
  for (auto& op : result) op.rval = 0;
  return result;
}

ceph::ref_t<MOSDOp> request(ceph_tid_t tid, const std::string& name, std::vector<OSDOp> ops) {
  const hobject_t object(object_t(name), "", CEPH_NOSNAP, hash, pool, "");
  spg_t pg(pg_t(hash, pool));
  int flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_KNOWN_REDIR | CEPH_OSD_FLAG_SUPPORTSPOOLEIO;
  for (const auto& op : ops) {
    if (ceph_osd_op_mode_read(op.op.op) || op.op.op == CEPH_OSD_OP_CALL) flags |= CEPH_OSD_FLAG_READ;
    if (ceph_osd_op_mode_modify(op.op.op)) flags |= CEPH_OSD_FLAG_WRITE;
  }
  if (tid >= 5) flags |= CEPH_OSD_FLAG_IGNORE_OVERLAY | CEPH_OSD_FLAG_ENFORCE_SNAPC;
  auto req = ceph::make_message<MOSDOp>(incarnation, tid, object, pg, 11, flags, objecter_mask);
  if (tid == 3) req->set_snapid(CEPH_SNAPDIR);
  req->set_retry_attempt(0);
  req->set_mtime((flags & CEPH_OSD_FLAG_WRITE) ? utime_t(1700000000, 5) : utime_t());
  req->set_snap_seq(snapid_t(0));
  req->set_snaps({});
  req->ops = std::move(ops);
  return req;
}

void emit(const std::filesystem::path& root, const std::string& name, ceph::ref_t<MOSDOp> req,
          const std::vector<int>& codes) {
  require(req->get_payload().length() == 0 && req->get_data().length() == 0,
          "producer must start with empty segments");
  const auto tid = req->get_tid();
  req->set_seq(1);
  req->set_priority(CEPH_MSG_PRIO_DEFAULT);
  req->encode(objecter_mask, MSG_CRC_ALL, true);
  const auto& h = req->get_header();
  const auto& footer = req->get_footer();
  require(h.type == CEPH_MSG_OSD_OP && h.version == 6 && h.compat_version == 3 && h.tid == tid &&
          h.middle_len == 0, "native envelope differs");
  ceph_msg_header2 h2{};
  h2.seq = h.seq; h2.tid = h.tid; h2.type = h.type;
  h2.priority = h.priority; h2.version = h.version; h2.data_off = h.data_off;
  h2.ack_seq = 3; h2.flags = footer.flags;
  h2.compat_version = h.compat_version; h2.reserved = h.reserved;
  auto frame = ceph::msgr::v2::MessageFrame::Encode(h2, req->get_payload(), req->get_middle(), req->get_data());
  ceph::buffer::list header;
  header.append(reinterpret_cast<const char*>(&frame.header()), sizeof(frame.header()));
  write(root / (name + ".header.bin"), header);
  write(root / (name + ".front.bin"), req->get_payload());
  write(root / (name + ".middle.bin"), req->get_middle());
  write(root / (name + ".data.bin"), req->get_data());

  // The OSD side: a fresh object whose source is the OSD peer's name.
  auto decoded = ceph::make_message<MOSDOp>();
  auto source = h;
  source.src.type = CEPH_ENTITY_TYPE_OSD;
  source.src.num = 3;
  decoded->set_header(source);
  ceph::buffer::list front(req->get_payload()), data(req->get_data());
  decoded->set_payload(front);
  decoded->set_data(data);
  decoded->decode_payload();
  decoded->finish_decode();
  const osd_reqid_t reqid = decoded->get_reqid();
  require(reqid.name == entity_name_t::OSD(3) && reqid.inc == incarnation && reqid.tid == tid,
          "native request identity differs");
  require(decoded->get_client_inc() == incarnation && decoded->get_map_epoch() == 11 &&
          decoded->get_raw_pg() == pg_t(hash, pool) && decoded->get_retry_attempt() == 0 &&
          decoded->get_flags() == req->get_flags() && decoded->get_features() == objecter_mask && decoded->ops.size() == codes.size(),
          "native request decode differs");
  std::string ops;
  for (size_t i = 0; i < codes.size(); ++i) {
    require(decoded->ops[i].op.op == codes[i], "native operation decode differs");
    ops += (i ? "," : "") + std::to_string(codes[i]);
  }
  std::ofstream out(root / (name + ".decoded.json"));
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out << "{\"reqid\":\"" << reqid << "\",\"tid\":" << tid << ",\"client_inc\":" << incarnation
      << ",\"ops\":[" << ops << "]}\n";
  std::cout << name << " tid=" << tid << " reqid=" << reqid << " front=" << uint32_t(h.front_len)
            << " data=" << uint32_t(h.data_len) << "\n";
}
}

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: osd_objecter_native_encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    std::filesystem::create_directories(root);

    for (int index : {1, 2}) {
      ObjectOperation get;
      object_copy_cursor_t cursor;
      if (index == 2) {
        get.assert_version(13);
        cursor.attr_complete = true;
        cursor.data_offset = 4096;
      }
      get.copy_get(&cursor, 4096, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr,
                   nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr, nullptr);
      std::vector<int> codes{CEPH_OSD_OP_COPY_GET};
      if (index == 2) codes.insert(codes.begin(), CEPH_OSD_OP_ASSERT_VER);
      emit(root, index == 1 ? "get" : "continue", request(index, "obj", operations(std::move(get))), codes);
    }
    ObjectOperation snaps;
    snaps.list_snaps(static_cast<librados::snap_set_t*>(nullptr), nullptr);
    emit(root, "snaps", request(3, "obj", operations(std::move(snaps))), {CEPH_OSD_OP_LIST_SNAPS});
    ObjectOperation call;
    auto input = value("in");
    call.call("cls", "get", input);
    emit(root, "call", request(4, "obj", operations(std::move(call))), {CEPH_OSD_OP_CALL});
    ObjectOperation del;
    del.remove();
    emit(root, "delete", request(5, "obj", operations(std::move(del))), {CEPH_OSD_OP_DELETE});
    ObjectOperation flush;
    flush.copy_from(object_t("source"), CEPH_NOSNAP, object_locator_t(5), 13,
                    CEPH_OSD_COPY_FROM_FLAG_FLUSH | CEPH_OSD_COPY_FROM_FLAG_IGNORE_OVERLAY |
                    CEPH_OSD_COPY_FROM_FLAG_IGNORE_CACHE | CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE, 0);
    emit(root, "flush", request(6, "obj", operations(std::move(flush))), {CEPH_OSD_OP_COPY_FROM});

    for (std::string name : {"complete", "partial", "missing"}) {
      object_copy_data_t chunk;
      if (name != "missing") {
        chunk.size = 6;
        chunk.data = value(name == "partial" ? "abc" : "abcdef");
        chunk.cursor.attr_complete = true;
        chunk.cursor.data_offset = chunk.data.length();
        chunk.attrs["key"] = value("val");
        chunk.cursor.data_complete = chunk.cursor.omap_complete = name == "complete";
      }
      if (name != "partial") {
        chunk.reqids.emplace_back(osd_reqid_t(entity_name_t::OSD(3), 7, 9), 13);
        chunk.reqid_return_codes[0] = -2;
      }
      ceph::buffer::list bytes;
      chunk.encode(bytes, objecter_mask);
      write(root / (name + ".bin"), bytes);
    }

    constexpr uint64_t cluster = 0x2a04440011a1ea37ULL;
    require(OSDMap::get_significant_features(CEPH_FEATURES_ALL) !=
            OSDMap::get_significant_features(cluster), "map recoding branch");
    uuid_d fsid;
    require(fsid.parse("01000000-0000-0000-0000-000000000000"), "fsid");
    for (bool recode : {false, true}) {
      auto map = ceph::make_message<MOSDMap>(fsid, recode ? CEPH_FEATURES_ALL : cluster);
      if (recode) {
        OSDMap full;
        full.set_epoch(12);
        full.encode(map->maps[12], CEPH_FEATURES_ALL | CEPH_FEATURE_RESERVED);
      } else {
        map->incremental_maps[10] = value("a");
        map->incremental_maps[11] = value("b");
        map->maps[12] = value("full");
      }
      map->cluster_osdmap_trim_lower_bound = 2;
      map->newest_map = 12;
      map->encode(cluster, MSG_CRC_ALL, true);
      require(map->get_header().version == 4 && map->get_header().compat_version == 3, "map envelope");
      write(root / (recode ? "reencoded.bin" : "opaque.bin"), map->get_payload());
    }
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
