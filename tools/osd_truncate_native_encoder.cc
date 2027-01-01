// Development-only direct native extent truncate-field (READ, WRITE and
// TRUNCATE with truncate_size/truncate_seq) payload encoder; never a product
// dependency.
// Retained vectors used Ceph 20.2.4, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// Ceph headers/library carry LGPL-2.1 notices. This wrapper only constructs
// public native objects and invokes their encoders; it copies no implementation.
// No decoded front is imported and no socket or network capture is used.
#include "native_features.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "msg/async/frames_v2.h"
#include "osdc/Objecter.h"
#include <cerrno>
#include <cstring>
#include <utility>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "native_vector.h"

namespace {
constexpr uint64_t features = native_policy::OSDFeatures;
// Pinned include/rados.h opcodes of the three extent operations.
static_assert(CEPH_OSD_OP_READ == 0x1201, "pinned READ opcode changed");
static_assert(CEPH_OSD_OP_WRITE == 0x2201, "pinned WRITE opcode changed");
static_assert(CEPH_OSD_OP_TRUNCATE == 0x2203, "pinned TRUNCATE opcode changed");
static_assert(sizeof(ceph_osd_op) == 38, "pinned packed ceph_osd_op size changed");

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

// One logical request: its ops plus the request-level fields that
// Objecter::_prepare_osd_op passes through the public set_snapid,
// set_snap_seq and set_snaps setters (Objecter.cc 3394-3396).
struct Vector {
  std::vector<OSDOp> ops;
  snapid_t snap;
  snapid_t snap_seq;
  std::vector<snapid_t> snaps;
  int extra_flags;
  utime_t mtime;
};

// The CephFS data path (Client::_read -> Filer::read_trunc ->
// Objecter::sg_read_trunc -> Objecter::read_trunc, Objecter.h 3383-3402)
// builds one READ per object extent: CEPH_OSD_OP_READ with the extent
// offset/length, the inode's truncate_size and truncate_seq and op flags 0.
// The same fields are set here on the op added by the public
// ObjectOperation::add_data (Objecter.h 176-181): read 4~12 with
// truncate_size 10 and truncate_seq 3 on the head.
Vector read_vector() {
  ObjectOperation operation;
  ceph::buffer::list none;
  operation.add_data(CEPH_OSD_OP_READ, 4, 12, none);
  OSDOp& op = operation.ops.back();
  op.op.extent.truncate_size = 10;
  op.op.extent.truncate_seq = 3;
  op.op.flags = 0;
  return {operations(std::move(operation)), snapid_t(CEPH_NOSNAP), snapid_t(0),
          {}, 0, utime_t()};
}

// The write path (Client::_write -> Filer::write_trunc ->
// Objecter::sg_write_trunc -> Objecter::write_trunc, Objecter.h 3550-3573)
// sends WRITE with truncate_size/truncate_seq; the public
// ObjectOperation::write(off, bl, truncate_size, truncate_seq) builder
// (570-577) sets exactly those fields: write "truncate" at 8 with
// truncate_size 10 and truncate_seq 2, snap context {1, []}.
Vector write_vector() {
  ObjectOperation operation;
  auto data = value("truncate");
  operation.write(8, data, 10, 2);
  return {operations(std::move(operation)), snapid_t(CEPH_NOSNAP), snapid_t(1),
          {}, 0, utime_t(1739999999, 5)};
}

// Objecter::trunc (Objecter.h 3643-3661) sends CEPH_OSD_OP_TRUNCATE with
// extent.offset = truncate_size = trunc_size and the sequence, length 0.
// The public ObjectOperation::truncate(off) builder (606-609) adds the
// TRUNCATE with offset 10 and length 0; the sequence fields are set as
// Objecter::trunc does: truncate_size 10, truncate_seq 3, snap context {1, []}.
Vector trunc_vector() {
  ObjectOperation operation;
  operation.truncate(10);
  OSDOp& op = operation.ops.back();
  op.op.extent.truncate_size = 10;
  op.op.extent.truncate_seq = 3;
  return {operations(std::move(operation)), snapid_t(CEPH_NOSNAP), snapid_t(1),
          {}, 0, utime_t(1739999999, 6)};
}

using native_vector::hex;

void write_decoder_receipt(const std::filesystem::path& root,
                           const std::string& name,
                           const std::vector<OSDOp>& ops, bool reply) {
  std::ofstream out(root / (name + ".decoded-ops.json"));
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out << "[";
  for (size_t i = 0; i != ops.size(); ++i) {
    const auto& op = ops[i];
    if (i) out << ",";
    const auto* packed = reinterpret_cast<const char*>(&op.op);
    out << "{\"code\":" << uint16_t(op.op.op)
        << ",\"flags\":" << uint32_t(op.op.flags);
    if (op.op.op == CEPH_OSD_OP_ROLLBACK) {
      out << ",\"snapid\":" << uint64_t(op.op.snap.snapid);
    } else {
      out << ",\"offset\":" << uint64_t(op.op.extent.offset)
          << ",\"length\":" << uint64_t(op.op.extent.length)
          << ",\"truncate_size\":" << uint64_t(op.op.extent.truncate_size)
          << ",\"truncate_seq\":" << uint32_t(op.op.extent.truncate_seq);
    }
    out << ",\"payload_len\":" << uint32_t(op.op.payload_len)
        << ",\"union_hex\":\"" << hex(std::string(packed + 6, 28))
        << "\",\"indata_hex\":\"" << hex(op.indata.to_str())
        << "\",\"outdata_hex\":\"" << hex(op.outdata.to_str()) << "\"";
    if (reply) {
      out << ",\"result\":" << int(op.rval);
    }
    out << "}";
  }
  out << "]\n";
}

// Native op modes derive READ or WRITE; ORDERSNAP is an explicit request
// flag, and ONDISK and RETURNVEC are always requested.
ceph::ref_t<MOSDOp> request(const Vector& source) {
  const hobject_t object(object_t("trunc-codec"), "route-key", CEPH_NOSNAP,
                         0x11223344, 7, "tenant");
  spg_t pg(pg_t(0x11223344, 7));
  int request_flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC |
                      source.extra_flags;
  for (const auto& op : source.ops) {
    if (ceph_osd_op_mode_read(op.op.op)) request_flags |= CEPH_OSD_FLAG_READ;
    if (ceph_osd_op_mode_modify(op.op.op)) request_flags |= CEPH_OSD_FLAG_WRITE;
  }
  const bool write = request_flags & CEPH_OSD_FLAG_WRITE;
  if (write == bool(request_flags & CEPH_OSD_FLAG_READ))
    throw std::runtime_error("native op modes no longer select READ or WRITE alone");
  if (!write && (source.mtime != utime_t() || source.snap_seq != snapid_t(0) ||
                 !source.snaps.empty()))
    throw std::runtime_error("read vector carries a write-only input");
  auto req = ceph::make_message<MOSDOp>(1, 77, object, pg, 11,
                                      request_flags, features);
  req->set_snapid(source.snap);
  req->set_snap_seq(source.snap_seq);
  req->set_snaps(source.snaps);
  req->ops = source.ops;
  req->set_mtime(source.mtime);
  req->set_retry_attempt(0);
  return req;
}

void emit(const std::filesystem::path& root, const std::string& name,
          Message& message) {
  native_vector::emit(root, name, message, features);
}

// Completion through the execute_ctx reply (PrimaryLogPG.cc 4309-4311),
// which the read or commit path finishes with ACK|ONDISK. The explicit
// acktype, versions and per-op outputs are logical inputs of each vector.
constexpr native_vector::OperationCodec codec{features, emit, write_decoder_receipt, true};

}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: native-truncate-encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    std::filesystem::create_directories(root);
    codec.emit_snapshot(root, "truncate-native-request-v6-read", read_vector(), request);
    codec.emit_snapshot(root, "truncate-native-request-v6-write", write_vector(), request);
    codec.emit_snapshot(root, "truncate-native-request-v6-trunc", trunc_vector(), request);

    constexpr int completed = CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK;

    // do_read (PrimaryLogPG.cc 5849-5861): the object's truncate_seq (here
    // logically 2) is older than the op's 3 and 4+12 > truncate_size 10 < the
    // object size (logically 16), so the size becomes 10 and the extent
    // length is cut to 10 - 4 = 6, which the reply echoes with six bytes of
    // output; truncate_size and truncate_seq are echoed unchanged.
    // complete_read_ctx sets versions eversion_t() and user version 21
    // (9209-9210) and adds ACK|ONDISK (9220).
    auto read_source = read_vector();
    auto read_outputs = read_source.ops;
    read_outputs[0].op.extent.length = 6;
    read_outputs[0].outdata = value("ABCDEF");
    codec.reply(root, "truncate-native-reply-v6-read-clipped", request(read_source),
          read_outputs, 0, completed, eversion_t(), 21);

    // An old WRITE that arrives after the trim (6768-6777): the object's
    // truncate_seq (logically 3) is newer than the op's 2 and 8+8 exceeds the
    // object size (logically 10), so the extent length becomes 10 - 8 = 2 and
    // the input is cut to two bytes. The commit path replies with the
    // trimmed extent, no output, result 0 and the commit versions (11'22,
    // user 22; 4325, 4387).
    auto write_source = write_vector();
    auto write_outputs = write_source.ops;
    write_outputs[0].op.extent.length = 2;
    codec.reply(root, "truncate-native-reply-v6-write-trimmed", request(write_source),
          write_outputs, 0, completed, eversion_t(11, 22), 22);

    // A sequenced TRUNCATE whose truncate_seq 3 is not newer than the
    // object's (logically 3) is a no-op (6986-6992) that still commits as a
    // write: the extent is echoed unchanged with result 0 and versions 11'23,
    // user 23.
    auto trunc_source = trunc_vector();
    codec.reply(root, "truncate-native-reply-v6-trunc-noop", request(trunc_source),
          trunc_source.ops, 0, completed, eversion_t(11, 23), 23);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 1;
  }
}
