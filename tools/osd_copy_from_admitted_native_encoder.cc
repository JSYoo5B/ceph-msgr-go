// Development-only Ceph 20.2.4 native encoder; never a product dependency.
// Pinned commit: 7f793731f1b39eb4f465e960113d2363c311b964.
// Ceph headers/library are LGPL-2.1. This wrapper constructs public objects
// and invokes unchanged native codecs; no Ceph implementation is copied.
//
// Each request is built by the native ObjectOperation helpers
// (osdc/Objecter.h copy_from, copy_from2, setxattr, rmxattr) and encoded once
// by the canonical Message::encode, which selects MOSDOp v8 or v9 from the
// features (SERVER_SQUID selects v9). Request flags are what the native
// write submission derives from the operation modes (WRITE) plus this
// repository's fixed ONDISK|RETURNVEC. The closed shapes are the COPY_FROM and
// COPY_FROM2 inputs the Go client admits on the replicated-PG profiles: head,
// truncate, snapshot with version and fadvise, the source-read copy flags, the
// xattr suffix under a write SnapContext and an erasure-coded shard. v6 is
// produced only for the shapes that have no v6 vector in
// copy-from-native.json. Nothing about copy execution follows.
#include "native_features.h"
#include "messages/MOSDOp.h"
#include "msg/async/frames_v2.h"
#include "osdc/Objecter.h"
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
#ifdef HAVE_JAEGER
#error "Closed admitted COPY_FROM oracle requires official WITH_JAEGER=OFF"
#endif
static_assert(CEPH_OSD_OP_COPY_FROM == 0x221a);
static_assert(CEPH_OSD_OP_COPY_FROM2 == 0x222d);
static_assert(CEPH_OSD_COPY_FROM_FLAG_IGNORE_OVERLAY == 2);
static_assert(CEPH_OSD_COPY_FROM_FLAG_IGNORE_CACHE == 4);
static_assert(CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE == 8);
static_assert(CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ == 32);
// Default implemented features of each request version. The source-read copy
// flags travel in the operation union; no request feature changes for them.
uint64_t features(unsigned version) {
  if (version == 6) return native_policy::OSDFeatures;
  if (version == 8) return native_policy::replicatedPGReplyV8Features;
  if (version == 9) return native_policy::replicatedPGRequestV9Features;
  throw std::runtime_error("unsupported oracle request version");
}
std::string hex(const std::string& bytes) {
  constexpr char digits[] = "0123456789abcdef";
  std::string result;
  for (unsigned char byte : bytes) {
    result += digits[byte >> 4]; result += digits[byte & 15];
  }
  return result;
}
void write(const std::filesystem::path& path, const ceph::buffer::list& bytes) {
  std::ofstream out(path, std::ios::binary);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  const auto value = bytes.to_str(); out.write(value.data(), value.size());
}
constexpr unsigned read_flags = CEPH_OSD_COPY_FROM_FLAG_IGNORE_OVERLAY |
  CEPH_OSD_COPY_FROM_FLAG_IGNORE_CACHE | CEPH_OSD_COPY_FROM_FLAG_MAP_SNAP_CLONE;
struct Shape {
  bool copy2; snapid_t snap; version_t version; unsigned flags;
  uint32_t truncate_seq; uint64_t truncate_size; unsigned fadvise;
  bool xattrs; int shard;
};
// Closed shapes. These are request layouts, not copy results.
Shape shape_of(const std::string& shape) {
  const snapid_t head(CEPH_NOSNAP);
  const version_t v = 0x0102030405060708ULL;
  const unsigned seq = CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL;
  const unsigned trunc = CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ;
  if (shape == "copy-head") return {false, head, 0, 0, 0, 0, 0, false, -1};
  if (shape == "copy2-head") return {true, head, 0, 0, 0, 0, 0, false, -1};
  if (shape == "copy2-truncate") return {true, head, 0, trunc, 9, 0xfedcba98ULL, 0, false, -1};
  if (shape == "copy-snapshot") return {false, snapid_t(6), v, 0, 0, 0, seq, false, -1};
  if (shape == "copy2-snapshot") return {true, snapid_t(6), v, 0, 0, 0, seq, false, -1};
  if (shape == "copy-read-flags") return {false, snapid_t(6), v, read_flags, 0, 0, seq, false, -1};
  if (shape == "copy2-read-flags-truncate") return {true, snapid_t(6), v, read_flags | trunc, 9, 0xfedcba98ULL, seq, false, -1};
  if (shape == "copy2-truncate-xattrs") return {true, head, 0, trunc, 9, 0xfedcba98ULL, 0, true, -1};
  if (shape == "copy-shard") return {false, head, 0, 0, 0, 0, 0, false, 2};
  throw std::runtime_error("unknown closed COPY_FROM shape");
}
ceph::ref_t<MOSDOp> request(unsigned version, const std::string& name) {
  const Shape s = shape_of(name);
  if (version == 6 && s.shard >= 0)
    throw std::runtime_error("v6 carries no shard");
  ObjectOperation op;
  object_locator_t source(8);
  source.key = "source-key";
  source.nspace = "source-ns";
  const object_t object("src\x01\xc3\xa9");
  if (s.copy2)
    op.copy_from2(object, s.snap, source, s.version, s.flags, s.truncate_seq, s.truncate_size, s.fadvise);
  else
    op.copy_from(object, s.snap, source, s.version, s.flags, s.fadvise);
  if (s.xattrs) {
    ceph::buffer::list value;
    value.append("v\0\xff", 3);
    op.setxattr("user.copy", value);
    op.rmxattr("user.old");
  }
  int flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC;
  for (const auto& o : op.ops) {
    if (ceph_osd_op_mode_read(o.op.op)) flags |= CEPH_OSD_FLAG_READ;
    if (ceph_osd_op_mode_modify(o.op.op)) flags |= CEPH_OSD_FLAG_WRITE;
  }
  if ((flags & CEPH_OSD_FLAG_READ) || !(flags & CEPH_OSD_FLAG_WRITE))
    throw std::runtime_error("copy must derive WRITE alone");
  const hobject_t target(object_t("copy-codec"), "route-key", CEPH_NOSNAP,
                         0x11223344, 7, "tenant");
  // v6 transmits the raw hash pg_t; modern versions the caller's actual PG.
  spg_t pg(pg_t(version == 6 ? 0x11223344 : 0x44, 7), shard_id_t(s.shard));
  auto req = ceph::make_message<MOSDOp>(1, 77, target, pg, 11, flags, features(version));
  req->set_retry_attempt(0);
  req->set_mtime(utime_t(1700000000, 5));
  if (s.xattrs) {
    req->set_snap_seq(snapid_t(7));
    req->set_snaps({snapid_t(7), snapid_t(5), snapid_t(2)});
  } else {
    req->set_snap_seq(snapid_t(0)); req->set_snaps({});
  }
  req->ops.assign(op.ops.begin(), op.ops.end());
  for (auto& item : req->ops) item.rval = 0;
  return req;
}
void emit(const std::filesystem::path& root, const std::string& name,
          const std::string& shape, unsigned version, MOSDOp& source) {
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
      locator.pool!=7 || locator.hash!=-1 || locator.key!="route-key" ||
      locator.nspace!="tenant" || decoded->ops.size()!=source.ops.size() ||
      decoded->get_retry_attempt()!=0)
    throw std::runtime_error("fresh native decoder changed copy request identity/flags");
  for (size_t i=0;i<source.ops.size();++i) {
    const auto& a=source.ops[i]; const auto& b=decoded->ops[i];
    if (std::memcmp(&a.op,&b.op,sizeof(ceph_osd_op)) || a.indata.to_str()!=b.indata.to_str() ||
        b.op.payload_len!=b.indata.length() || b.rval!=0 || b.outdata.length())
      throw std::runtime_error("fresh native decoder changed an operation union/input/result");
  }
  // Decode the copy input with the native decoders, in the order the pinned
  // PrimaryLogPG COPY_FROM handler reads it. COPY_FROM2 always carries the
  // builder's truncate pair; the handler reads it only with TRUNCATE_SEQ.
  using ceph::decode;
  const auto& copy=decoded->ops[0];
  object_t src; object_locator_t src_oloc; uint32_t seq=0; uint64_t size=0;
  auto p=copy.indata.cbegin();
  decode(src,p); decode(src_oloc,p);
  if (copy.op.op==CEPH_OSD_OP_COPY_FROM2) { decode(seq,p); decode(size,p); }
  if (!p.end()) throw std::runtime_error("copy indata has trailing bytes");
  const Shape s=shape_of(shape);
  if (src.name!="src\x01\xc3\xa9" || src_oloc.pool!=8 || src_oloc.key!="source-key" ||
      src_oloc.nspace!="source-ns" || src_oloc.hash!=-1 || seq!=s.truncate_seq ||
      size!=s.truncate_size || copy.op.copy_from.snapid!=s.snap.val ||
      copy.op.copy_from.src_version!=s.version || copy.op.copy_from.flags!=s.flags ||
      copy.op.copy_from.src_fadvise_flags!=s.fadvise)
    throw std::runtime_error("native copy input decodes to a different shape");
  std::ofstream out(root/(name+".decoded.json"));
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out << "{\"features\":" << decoded->get_features()
      << ",\"flags\":" << decoded->get_flags()
      << ",\"pool\":" << decoded->get_spg().pool()
      << ",\"seed\":" << decoded->get_spg().ps()
      << ",\"shard\":" << static_cast<int>(decoded->get_spg().shard)
      << ",\"raw_hash\":" << decoded->get_hobj().get_hash()
      << ",\"client_inc\":1,\"reqid_inc\":1,\"reqid_tid\":77,\"epoch\":11"
      << ",\"locator_hash\":-1,\"object\":\"copy-codec\",\"key\":\"route-key\",\"namespace\":\"tenant\""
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
  out << "],\"copy_from\":{\"object_hex\":\"" << hex(src.name)
      << "\",\"pool\":" << src_oloc.pool
      << ",\"key_hex\":\"" << hex(src_oloc.key)
      << "\",\"namespace_hex\":\"" << hex(src_oloc.nspace)
      << "\",\"hash\":" << src_oloc.hash
      << ",\"snap\":" << copy.op.copy_from.snapid
      << ",\"version\":" << copy.op.copy_from.src_version
      << ",\"flags\":" << unsigned(copy.op.copy_from.flags)
      << ",\"fadvise\":" << copy.op.copy_from.src_fadvise_flags
      << ",\"truncate_sequence\":" << seq
      << ",\"truncate_size\":" << size << "}}\n";
  // The independently decoded object is never encoded again.
}
} // namespace
int main(int argc,char** argv) {
  try {
    if (argc!=2) throw std::runtime_error("usage: native-copy-from-admitted-encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    if (!std::filesystem::create_directory(root))
      throw std::runtime_error("output directory must not exist");
    const std::vector<std::string> modern = {"copy-head", "copy2-head", "copy2-truncate",
      "copy-snapshot", "copy2-snapshot", "copy-read-flags", "copy2-read-flags-truncate",
      "copy2-truncate-xattrs", "copy-shard"};
    const std::vector<std::string> legacy = {"copy-read-flags", "copy2-read-flags-truncate",
      "copy2-truncate-xattrs"};
    for (unsigned version : {6U,8U,9U})
      for (const auto& shape : version == 6 ? legacy : modern) {
        const auto name="copy-from-native-v"+std::to_string(version)+"-"+shape;
        auto req=request(version,shape); emit(root,name,shape,version,*req);
      }
    return 0;
  } catch(const std::exception& error) { std::cerr<<error.what()<<"\n";return 1; }
}
