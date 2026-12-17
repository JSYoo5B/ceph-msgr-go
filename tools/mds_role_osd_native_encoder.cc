// Development-only wrapper around unchanged Ceph Tentacle v20.2.4 headers
// and ceph-common, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// LGPL-2.1 native implementation is invoked, not copied. No Go wire bytes
// are inputs. Every vector is produced by a fresh native MOSDOp through the
// canonical Message::encode, and decoded again by a different fresh native
// object whose fields are checked before the vector is written.
//
// Vectors for the MDS daemon role's OSD traffic: MOSDOp as an MDS's
// Objecter builds it on an OSD session with the MDS role's OSD mask (Go
// session.MDSOSDFeatures, which selects the v6 encoding), for the operation
// shapes the pinned MDS issues: a journal append (Journaler), a dirfrag
// commit (CDir::_omap_commit: create, omap header, values and removed keys),
// a backtrace store (CInode::store_backtrace: setxattr parent) and a dirfrag
// fetch (CDir::_omap_fetch: omap header, values page, getxattr). The four
// requests carry the MDS incarnation as client_inc and consecutive TIDs from
// one Objecter. The decoder side sets the message source to mds.1, as the
// OSD's messenger does for an MDS peer, and checks that MOSDOp::get_reqid
// derives mds.1 with the incarnation and the TID.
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
// The MDS role's OSD session mask (Go session.MDSOSDFeatures).
constexpr uint64_t features = native_policy::MDSOSDFeatures;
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
  int flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC;
  for (const auto& op : ops) {
    if (ceph_osd_op_mode_read(op.op.op)) flags |= CEPH_OSD_FLAG_READ;
    if (ceph_osd_op_mode_modify(op.op.op)) flags |= CEPH_OSD_FLAG_WRITE;
  }
  auto req = ceph::make_message<MOSDOp>(incarnation, tid, object, pg, 11, flags, features);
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
  req->encode(features, MSG_CRC_ALL, true);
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

  // The OSD side: a fresh object whose source is the MDS peer's name.
  auto decoded = ceph::make_message<MOSDOp>();
  auto source = h;
  source.src.type = CEPH_ENTITY_TYPE_MDS;
  source.src.num = 1;
  decoded->set_header(source);
  ceph::buffer::list front(req->get_payload()), data(req->get_data());
  decoded->set_payload(front);
  decoded->set_data(data);
  decoded->decode_payload();
  decoded->finish_decode();
  const osd_reqid_t reqid = decoded->get_reqid();
  require(reqid.name == entity_name_t::MDS(1) && reqid.inc == incarnation && reqid.tid == tid,
          "native request identity differs");
  require(decoded->get_client_inc() == incarnation && decoded->get_map_epoch() == 11 &&
          decoded->get_raw_pg() == pg_t(hash, pool) && decoded->get_retry_attempt() == 0 &&
          decoded->get_features() == features && decoded->ops.size() == codes.size(),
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
    if (argc != 2) throw std::runtime_error("usage: mds_role_osd_native_encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    std::filesystem::create_directories(root);

    ObjectOperation journal;
    journal.write(4194304, value("journal entry payload"));
    emit(root, "mds-osd-journal-write", request(1, "200.00000001", operations(std::move(journal))),
         {CEPH_OSD_OP_WRITE});

    ObjectOperation commit;
    commit.create(false);
    commit.omap_set_header(value(std::string("fnode\0\x01", 7)));
    commit.omap_set(std::map<std::string, ceph::buffer::list>{{"a_head", value("A")}, {"c_head", value("CC")}});
    commit.omap_rm_keys(std::set<std::string>{"b_head"});
    emit(root, "mds-osd-dirfrag-commit", request(2, "10000000000.00000000", operations(std::move(commit))),
         {CEPH_OSD_OP_CREATE, CEPH_OSD_OP_OMAPSETHEADER, CEPH_OSD_OP_OMAPSETVALS, CEPH_OSD_OP_OMAPRMKEYS});

    ObjectOperation backtrace;
    backtrace.setxattr("parent", value(std::string("\x05\x04" "backtrace", 11)));
    emit(root, "mds-osd-backtrace-store", request(3, "10000000001.00000000", operations(std::move(backtrace))),
         {CEPH_OSD_OP_SETXATTR});

    ObjectOperation fetch;
    fetch.omap_get_header(static_cast<ceph::buffer::list*>(nullptr), static_cast<int*>(nullptr));
    fetch.omap_get_vals(std::string(), std::string(), 16, nullptr, nullptr, nullptr);
    fetch.getxattr("parent", nullptr, nullptr);
    emit(root, "mds-osd-dirfrag-fetch", request(4, "10000000000.00000000", operations(std::move(fetch))),
         {CEPH_OSD_OP_OMAPGETHEADER, CEPH_OSD_OP_OMAPGETVALS, CEPH_OSD_OP_GETXATTR});
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
