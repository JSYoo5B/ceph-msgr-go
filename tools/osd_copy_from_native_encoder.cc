// Development-only direct native COPY_FROM request encoder; never a product dependency.
// Retained vectors used Ceph 20.2.4, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// Ceph headers/library carry LGPL-2.1 notices. This wrapper only constructs
// public native objects and invokes their encoders; it copies no implementation.
// No decoded front is imported and no socket or network capture is used.
#include "native_features.h"
#include "messages/MOSDOp.h"
#include "msg/async/frames_v2.h"
#include "osdc/Objecter.h"
#include <cstring>
#include <utility>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

#include "native_vector.h"

namespace {
constexpr uint64_t features = native_policy::OSDFeatures;

using native_vector::write_segment;

using native_vector::hex;

void verify_operations(const std::vector<OSDOp>& encoded,
                       const std::vector<OSDOp>& decoded) {
  if (encoded.size() != decoded.size())
    throw std::runtime_error("native decoder changed operation count");
  for (size_t i = 0; i != encoded.size(); ++i) {
    if (std::memcmp(&encoded[i].op, &decoded[i].op, sizeof(ceph_osd_op)) != 0 ||
        encoded[i].indata.to_str() != decoded[i].indata.to_str())
      throw std::runtime_error("native decoder changed packed union/result/data");
  }
}

void write_decoder_receipt(const std::filesystem::path& root,
                           const std::string& name,
                           const std::vector<OSDOp>& ops) {
  std::ofstream out(root / (name + ".decoded-ops.json"));
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out << "[";
  for (size_t i = 0; i != ops.size(); ++i) {
    const auto& op = ops[i];
    if (i) out << ",";
    const auto* packed = reinterpret_cast<const char*>(&op.op);
    out << "{\"code\":" << uint16_t(op.op.op)
        << ",\"flags\":" << uint32_t(op.op.flags);
    out << ",\"payload_len\":" << uint32_t(op.op.payload_len)
        << ",\"union_hex\":\"" << hex(std::string(packed + 6, 28))
        << "\",\"indata_hex\":\"" << hex(op.indata.to_str())
        << "\",\"outdata_hex\":\"" << hex(op.outdata.to_str()) << "\"";
    out << "}";
  }
  out << "]\n";
}

// These are explicit native inputs; no Go front or data is imported.
std::vector<OSDOp> operations(const std::string& shape) {
  ObjectOperation op;
  object_locator_t source(8);
  source.key = "source-key";
  source.nspace = "source-ns";
  const object_t object("src\x01\xc3\xa9");
  const bool snapshot = shape.find("snapshot") != std::string::npos;
  const snapid_t snap(snapshot ? 6 : CEPH_NOSNAP);
  const version_t version = snapshot ? 0x0102030405060708ULL : 0;
  const unsigned advice = snapshot ? CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL : 0;
  if (shape == "copy-head" || shape == "copy-snapshot") {
    op.copy_from(object, snap, source, version, 0, advice);
  } else {
    const bool truncate = shape == "copy2-truncate";
    op.copy_from2(object, snap, source, version,
                 truncate ? CEPH_OSD_COPY_FROM_FLAG_TRUNCATE_SEQ : 0,
                 truncate ? 9 : 0, truncate ? 0xfedcba98ULL : 0, advice);
  }
  return std::vector<OSDOp>(op.ops.begin(), op.ops.end());
}

ceph::ref_t<MOSDOp> request(const std::string& shape) {
  const hobject_t object(object_t("copy-codec"), "route-key", CEPH_NOSNAP,
                         0x11223344, 7, "tenant");
  spg_t pg(pg_t(0x11223344, 7));
  auto ops = operations(shape);
  int flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC;
  for (const auto& op : ops) {
    if (ceph_osd_op_mode_read(op.op.op)) flags |= CEPH_OSD_FLAG_READ;
    if (ceph_osd_op_mode_modify(op.op.op)) flags |= CEPH_OSD_FLAG_WRITE;
  }
  if ((flags & CEPH_OSD_FLAG_READ) || !(flags & CEPH_OSD_FLAG_WRITE))
    throw std::runtime_error("copy must derive WRITE alone");
  auto req = ceph::make_message<MOSDOp>(1, 77, object, pg, 11, flags, features);
  req->set_retry_attempt(0);
  req->set_mtime(utime_t(1700000000, 5));
  req->set_snap_seq(snapid_t(0));
  req->set_snaps({});
  req->ops = std::move(ops);
  return req;
}

void emit(const std::filesystem::path& root, const std::string& name,
          Message& message) {
  native_vector::emit(root, name, message, features);
}


void decode_request(const std::filesystem::path& root, const std::string& name,
                    const MOSDOp& source) {
  auto decoded = ceph::make_message<MOSDOp>();
  decoded->set_header(source.get_header());
  ceph::buffer::list payload(source.get_payload());
  decoded->set_payload(payload);
  decoded->set_data(source.get_data());
  decoded->decode_payload();
  verify_operations(source.ops, decoded->ops);
  write_decoder_receipt(root, name, decoded->ops);
  // This separately decoded object is never passed to an encoder.
}

}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: native-copy-from-encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    if (std::filesystem::exists(root))
      throw std::runtime_error("output must be fresh");
    std::filesystem::create_directories(root);
    for (const auto& shape : {"copy-head", "copy2-head", "copy2-truncate",
                              "copy-snapshot", "copy2-snapshot"}) {
      const auto name = std::string("copy-from-native-request-v6-") + shape;
      auto req = request(shape);
      emit(root, name, *req);
      decode_request(root, name, *req);
      // Decode the operation inputs separately from MOSDOp's opaque indata.
      const auto& op = req->ops.at(0);
      auto p = op.indata.cbegin();
      object_t object;
      object_locator_t locator;
      decode(object, p);
      decode(locator, p);
      uint32_t sequence = 0;
      uint64_t size = 0;
      if (op.op.op == CEPH_OSD_OP_COPY_FROM2) {
        decode(sequence, p);
        decode(size, p);
      }
      const bool truncate = std::string(shape) == "copy2-truncate";
      if (!p.end() || object.name != "src\x01\xc3\xa9" || locator.pool != 8 ||
          locator.key != "source-key" || locator.nspace != "source-ns" ||
          locator.hash != -1 || sequence != (truncate ? 9U : 0U) ||
          size != (truncate ? 0xfedcba98ULL : 0ULL))
        throw std::runtime_error("native source input decoder differs");
      std::ofstream receipt(root / (name + ".decoded-source.json"));
      receipt.exceptions(std::ios::failbit | std::ios::badbit);
      receipt << "{\"object_hex\":\"" << hex(object.name)
              << "\",\"pool\":" << locator.pool
              << ",\"key_hex\":\"" << hex(locator.key)
              << "\",\"namespace_hex\":\"" << hex(locator.nspace)
              << "\",\"hash\":" << locator.hash
              << ",\"truncate_sequence\":" << sequence
              << ",\"truncate_size\":" << size << "}\n";
    }
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 1;
  }
}
