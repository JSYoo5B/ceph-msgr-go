// Development-only Ceph 20.2.4 native encoder; never a product dependency.
// Pinned commit: 7f793731f1b39eb4f465e960113d2363c311b964.
// Ceph headers/library are LGPL-2.1. This wrapper constructs public objects
// and invokes unchanged native codecs; no Ceph implementation is copied.
//
// It closes the request byte-parity gap of the opcode inventory: the six
// implemented opcodes that no other retained native suite encodes. Each
// request carries one operation built by the native ObjectOperation helper
// (osdc/Objecter.h is_dirty, undirty, set_redirect, unset_manifest and pg_nls
// with a filter; osdc/Objecter.cc scrub_ls). Object requests follow the
// librados callers: ISDIRTY is an ObjectReadOperation (READ), UNDIRTY,
// SET_REDIRECT and UNSET_MANIFEST are ObjectWriteOperations (WRITE, with an
// mtime). SET_REDIRECT names the head of its target without WITH_REFERENCE,
// as librados set_redirect does with an IoCtx at the head (snap_seq NOSNAP).
// PG requests are PG operations (READ|PGOP) addressed by an empty object
// whose hash is the actual PG seed, as Objecter::pg_read sends them.
// ONDISK|RETURNVEC are the fixed header flags of this repository's encoder
// and are set explicitly for byte comparison. The features are the default
// implemented set without OSD_CACHEPOOL.
#include "native_features.h"
#include "messages/MOSDOp.h"
#include "msg/async/frames_v2.h"
#include "osdc/Objecter.h"
#include "include/rados/rados_types.hpp"
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
#ifdef HAVE_JAEGER
#error "Closed inventory oracle requires official WITH_JAEGER=OFF"
#endif
static_assert(CEPH_OSD_OP_ISDIRTY == 0x121d);
static_assert(CEPH_OSD_OP_UNDIRTY == 0x221c);
static_assert(CEPH_OSD_OP_SET_REDIRECT == 0x2227);
static_assert(CEPH_OSD_OP_UNSET_MANIFEST == 0x222a);
static_assert(CEPH_OSD_OP_PGNLS_FILTER == 0x1506);
static_assert(CEPH_OSD_OP_SCRUBLS == 0x1507);
static_assert(CEPH_OSD_FLAG_PGOP == 0x400);
static_assert(CEPH_FEATURE_OSD_CACHEPOOL == (1ULL << 35));
uint64_t features(unsigned version) {
  uint64_t value = 0;
  if (version == 6) value = native_policy::OSDFeatures;
  else if (version == 8) value = native_policy::replicatedPGReplyV8Features;
  else if (version == 9) value = native_policy::replicatedPGRequestV9Features;
  else throw std::runtime_error("unsupported oracle request version");
  if (value & CEPH_FEATURE_OSD_CACHEPOOL)
    throw std::runtime_error("inventory vectors must not carry the cache-pool capability");
  return value;
}
std::string hex(const std::string& bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  for (unsigned char byte : bytes) {
    result += digits[byte >> 4]; result += digits[byte & 15];
  }
  return result;
}
std::string quoted(const std::string& value) {
  for (unsigned char c : value)
    if (c < 0x20 || c == '"' || c == '\\' || c > 0x7e)
      throw std::runtime_error("oracle strings are plain ASCII");
  return "\"" + value + "\"";
}
void write(const std::filesystem::path& path, const ceph::buffer::list& bytes) {
  std::ofstream out(path, std::ios::binary);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  const auto value = bytes.to_str(); out.write(value.data(), value.size());
}

const std::vector<std::string> shapes = {
  "isdirty", "undirty", "set-redirect", "unset-manifest",
  "pgnls-filter", "scrubls-objects", "scrubls-snapsets"};

bool pg_shape(const std::string& shape) {
  return shape == "pgnls-filter" || shape.rfind("scrubls-", 0) == 0;
}

// Handler outputs are never run: the oracle encodes requests only.
std::vector<librados::inconsistent_obj_t> scrub_objects;
std::vector<librados::inconsistent_snapset_t> scrub_snapsets;
uint32_t scrub_interval = 9;
int scrub_rval = 0;
bool dirty = false;
int dirty_rval = 0;

// These are request layouts, not assertions about manifest, dirty or scrub
// state, or any server result.
ceph::ref_t<MOSDOp> request(unsigned version, const std::string& shape) {
  using ceph::encode;
  ObjectOperation op;
  int mode = 0;
  bool write_op = false;
  if (shape == "isdirty") { op.is_dirty(&dirty, &dirty_rval); mode = CEPH_OSD_FLAG_READ; }
  else if (shape == "undirty") { op.undirty(); mode = CEPH_OSD_FLAG_WRITE; write_op = true; }
  else if (shape == "set-redirect") {
    object_locator_t target(7, "tenant");
    target.key = "redirect-key";
    op.set_redirect(object_t("redirect-target"), CEPH_NOSNAP, target, 5, 0);
    mode = CEPH_OSD_FLAG_WRITE; write_op = true;
  }
  else if (shape == "unset-manifest") { op.unset_manifest(); mode = CEPH_OSD_FLAG_WRITE; write_op = true; }
  else if (shape == "pgnls-filter") {
    ceph::buffer::list filter;
    encode(std::string("plain"), filter);
    encode(std::string("_kx"), filter);
    encode(std::string("v"), filter);
    op.pg_nls(2, filter, hobject_t(), 9);
    mode = CEPH_OSD_FLAG_READ;
  }
  else if (shape == "scrubls-objects") {
    op.scrub_ls(librados::object_id_t("o", "n", "", 4), 5, &scrub_objects, &scrub_interval, &scrub_rval);
    mode = CEPH_OSD_FLAG_READ;
  }
  else if (shape == "scrubls-snapsets") {
    op.scrub_ls(librados::object_id_t("o", "n", "", 4), 5, &scrub_snapsets, &scrub_interval, &scrub_rval);
    mode = CEPH_OSD_FLAG_READ;
  }
  else throw std::runtime_error("unknown closed inventory shape");
  const bool pg = pg_shape(shape);
  if (op.ops.size() != 1 || op.ops[0].op.flags || ((op.flags & CEPH_OSD_FLAG_PGOP) != 0) != pg ||
      (ceph_osd_op_mode_modify(op.ops[0].op.op) != 0) != write_op ||
      (!write_op && !ceph_osd_op_mode_read(op.ops[0].op.op)))
    throw std::runtime_error("native builder changed its single operation or mode");
  // Object requests: v6 transmits the raw hash pg_t, later versions the
  // caller's actual PG. PG requests: an empty object whose hash is the
  // actual PG seed, in every version.
  const hobject_t object = pg
    ? hobject_t(object_t(""), "", CEPH_NOSNAP, 0x44, 7, shape == "pgnls-filter" ? "tenant" : "")
    : hobject_t(object_t("inventory-codec"), "route-key", CEPH_NOSNAP, 0x11223344, 7, "tenant");
  spg_t target(pg_t(pg || version != 6 ? 0x44 : 0x11223344, 7), shard_id_t(-1));
  int flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC | mode;
  if (pg) flags |= CEPH_OSD_FLAG_PGOP;
  auto req = ceph::make_message<MOSDOp>(1, 77, object, target, 11, flags, features(version));
  req->set_retry_attempt(0);
  req->set_mtime(write_op ? utime_t(1700000000, 123456789) : utime_t());
  req->set_snap_seq(snapid_t(0)); req->set_snaps({});
  req->ops.assign(op.ops.begin(), op.ops.end());
  for (auto& item : req->ops) item.rval = 0;
  return req;
}
void emit(const std::filesystem::path& root, const std::string& name,
          unsigned version, MOSDOp& source) {
  if (!source.empty_payload() || source.get_middle().length() ||
      source.get_data().length() || source.otel_trace.IsValid())
    throw std::runtime_error("native encoder input must be fresh and untraced");
  source.set_seq(1); source.set_priority(CEPH_MSG_PRIO_DEFAULT);
  // Exactly one canonical encode selects the version from native features.
  source.encode(features(version), MSG_CRC_ALL, true);
  const auto& header = source.get_header();
  const auto& footer = source.get_footer();
  if (header.type != 42 || header.version != version || header.compat_version != 3 ||
      header.front_len != source.get_payload().length() || header.middle_len ||
      header.data_len != source.get_data().length())
    throw std::runtime_error("canonical native message envelope differs");
  if (version >= 8 && source.get_payload().to_str().substr(63,24) != std::string(24,'\0'))
    throw std::runtime_error("native legacy trace is not empty");
  if (version == 9 && source.get_payload().to_str().substr(87,7) != std::string("\x01\x01\x01\0\0\0\0",7))
    throw std::runtime_error("native v9 OTEL envelope is not empty");
  // Offline projection into the real native v2 MessageFrame, not a live
  // ProtocolV2 session. Sequence/ACK/priority are explicit test inputs.
  ceph_msg_header2 h{};
  h.seq=header.seq; h.tid=header.tid; h.type=header.type;
  h.priority=header.priority; h.version=header.version;
  h.data_off=header.data_off; h.ack_seq=3; h.flags=footer.flags;
  h.compat_version=header.compat_version; h.reserved=header.reserved;
  auto frame=ceph::msgr::v2::MessageFrame::Encode(h, source.get_payload(),
                                               source.get_middle(), source.get_data());
  ceph::buffer::list encoded;
  encoded.append(reinterpret_cast<const char*>(&frame.header()), sizeof(frame.header()));
  if (encoded.length()!=41) throw std::runtime_error("native header2 size changed");
  write(root/(name+".header.bin"),encoded);
  write(root/(name+".front.bin"),source.get_payload());
  write(root/(name+".middle.bin"),source.get_middle());
  write(root/(name+".data.bin"),source.get_data());

  auto decoded=ceph::make_message<MOSDOp>();
  decoded->set_header(header);
  ceph::buffer::list payload(source.get_payload()); decoded->set_payload(payload);
  decoded->set_data(source.get_data()); decoded->decode_payload();
  const bool finished=decoded->finish_decode();
  if (finished != (version >= 8) || decoded->finish_decode() || decoded->otel_trace.IsValid())
    throw std::runtime_error("native partial/final decode or invalid trace differs");
  const auto locator=decoded->get_object_locator();
  if (decoded->get_spg()!=source.get_spg() || decoded->get_hobj()!=source.get_hobj() ||
      decoded->get_client_inc()!=1 || decoded->get_reqid().inc!=1 ||
      decoded->get_reqid().tid!=77 || decoded->get_map_epoch()!=11 ||
      decoded->get_flags()!=source.get_flags() || decoded->get_features()!=features(version) ||
      decoded->get_mtime()!=source.get_mtime() || decoded->get_snapid().val!=CEPH_NOSNAP ||
      decoded->get_snap_seq()!=source.get_snap_seq() || decoded->get_snaps()!=source.get_snaps() ||
      locator.pool!=7 || decoded->ops.size()!=source.ops.size() ||
      decoded->get_retry_attempt()!=0)
    throw std::runtime_error("fresh native decoder changed request identity/flags");
  for (size_t i=0;i<source.ops.size();++i) {
    const auto& a=source.ops[i]; const auto& b=decoded->ops[i];
    if (std::memcmp(&a.op,&b.op,sizeof(ceph_osd_op)) || !a.indata.contents_equal(b.indata) ||
        b.rval!=0 || b.outdata.length())
      throw std::runtime_error("fresh native decoder changed op union/flags/input/result");
  }
  std::ofstream out(root/(name+".decoded.json"));
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out << "{\"features\":" << decoded->get_features()
      << ",\"flags\":" << decoded->get_flags()
      << ",\"pool\":" << decoded->get_spg().pool()
      << ",\"seed\":" << decoded->get_spg().ps()
      << ",\"shard\":" << static_cast<int>(decoded->get_spg().shard)
      << ",\"raw_hash\":" << decoded->get_hobj().get_hash()
      << ",\"client_inc\":1,\"reqid_inc\":1,\"reqid_tid\":77,\"epoch\":11"
      << ",\"locator_hash\":" << locator.hash
      << ",\"object\":" << quoted(decoded->get_oid().name)
      << ",\"key\":" << quoted(locator.key)
      << ",\"namespace\":" << quoted(locator.nspace)
      << ",\"snap\":" << decoded->get_snapid().val
      << ",\"snap_seq\":" << decoded->get_snap_seq().val << ",\"snaps\":[";
  for (size_t i=0;i<decoded->get_snaps().size();++i) {
    if(i)out<<","; out<<decoded->get_snaps()[i].val;
  }
  out << "],\"retry_attempt\":" << decoded->get_retry_attempt()
      << ",\"mtime_seconds\":" << decoded->get_mtime().sec()
      << ",\"mtime_nanoseconds\":" << decoded->get_mtime().nsec()
      << ",\"otel_valid\":false,\"finish_decode_performed\":" << (finished?"true":"false")
      << ",\"second_finish_decode_needed\":false,\"operations\":[";
  for (size_t i=0;i<decoded->ops.size();++i) {
    if (i) out<<",";
    const auto& op=decoded->ops[i];
    const auto* packed=reinterpret_cast<const char*>(&op.op);
    out << "{\"code\":" << uint16_t(op.op.op)
        << ",\"flags\":" << uint32_t(op.op.flags)
        << ",\"payload_len\":" << uint32_t(op.op.payload_len)
        << ",\"union_hex\":\"" << hex(std::string(packed+6,28))
        << "\",\"indata_hex\":\"" << hex(op.indata.to_str())
        << "\",\"outdata_hex\":\"" << hex(op.outdata.to_str())
        << "\",\"result\":" << op.rval << "}";
  }
  out << "]}\n";
  // The independently decoded object is never encoded again.
}
} // namespace
int main(int argc,char** argv) {
  try {
    if (argc!=2) throw std::runtime_error("usage: native-inventory-encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    if (!std::filesystem::create_directory(root))
      throw std::runtime_error("output directory must not exist");
    for (unsigned version : {6U,8U,9U})
      for (const auto& shape : shapes) {
        const auto name="inventory-native-v"+std::to_string(version)+"-"+shape;
        auto req=request(version,shape); emit(root,name,version,*req);
      }
    return 0;
  } catch(const std::exception& error) { std::cerr<<error.what()<<"\n";return 1; }
}
