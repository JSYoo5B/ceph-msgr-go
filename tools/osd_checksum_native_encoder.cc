// Development-only direct native CHECKSUM payload encoder; never a product dependency.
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
#include <cstdlib>
#include <limits>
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

using native_vector::write_segment;

ceph::buffer::list value(const std::string& bytes) {
  ceph::buffer::list result;
  result.append(bytes);
  return result;
}

std::vector<OSDOp> all_operations(uint8_t type) {
 ObjectOperation op;
 ceph::buffer::list seed;
 if (type == CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH64)
  encode(uint64_t(0x0123456789abcdefULL), seed);
 else
  encode(uint32_t(type == CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C ? 0xffffffffU : 0x89abcdefU), seed);
 op.checksum(type, seed, 2, 8, 4,
             static_cast<ceph::buffer::list*>(nullptr), nullptr, nullptr);
 std::vector<OSDOp> result(op.ops.begin(), op.ops.end());
 for (auto& item : result) item.rval = 0;
 return result;
}

// Explicit logical handler outputs, not native live CHECKSUM execution.
ceph::buffer::list checksums(uint8_t type, bool trimmed) {
 ceph::buffer::list out;
 encode(uint32_t(trimmed ? 1 : 2), out);
 if (type == CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH64) {
  encode(uint64_t(0x1122334455667788ULL), out);
  if (!trimmed) encode(uint64_t(0xffeeddccbbaa0099ULL), out);
 } else {
  encode(uint32_t(0x11223344), out);
  if (!trimmed) encode(uint32_t(0xaabbccdd), out);
 }
 return out;
}

using native_vector::hex;

using native_vector::verify_operations;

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
    out << ",\"offset\":" << uint64_t(op.op.extent.offset)
        << ",\"length\":" << uint64_t(op.op.extent.length);
    out << ",\"payload_len\":" << uint32_t(op.op.payload_len)
        << ",\"union_hex\":\"" << hex(std::string(packed + 6, 28))
        << "\",\"indata_hex\":\"" << hex(op.indata.to_str())
        << "\",\"outdata_hex\":\"" << hex(op.outdata.to_str()) << "\"";
    if (reply) out << ",\"result\":" << int(op.rval);
    out << "}";
  }
  out << "]\n";
}

// CHECKSUM derives READ mode from the native opcode.
ceph::ref_t<MOSDOp> request(std::vector<OSDOp> ops) {
  const hobject_t object(object_t("checksum-codec"), "route-key", CEPH_NOSNAP,
                         0x11223344, 7, "tenant");
  spg_t pg(pg_t(0x11223344, 7));
  int request_flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC;
  for (const auto& op : ops) {
    if (ceph_osd_op_mode_read(op.op.op)) request_flags |= CEPH_OSD_FLAG_READ;
    if (ceph_osd_op_mode_modify(op.op.op)) request_flags |= CEPH_OSD_FLAG_WRITE;
  }
  if (!(request_flags & CEPH_OSD_FLAG_READ) || (request_flags & CEPH_OSD_FLAG_WRITE))
    throw std::runtime_error("native op modes no longer select READ alone");
  auto req = ceph::make_message<MOSDOp>(1, 77, object, pg, 11,
                                      request_flags, features);
  req->set_retry_attempt(0);
  // Read-only observation has no caller mtime.
  req->set_mtime(utime_t());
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
  verify_operations(source.ops, decoded->ops, false);
  write_decoder_receipt(root, name, decoded->ops, false);
  // This separately decoded object is never passed to an encoder.
}

void reply(const std::filesystem::path& root, const std::string& name,
           std::vector<OSDOp> input, std::vector<OSDOp> outputs,
           int aggregate_result, int acktype, eversion_t replay,
           version_t user) {
  auto req = request(std::move(input));
  req->encode_payload(features);
  // Public constructor keeps request mode bits and replaces only completion
  // flags. The acktype is an explicit logical input of each vector.
  auto response = ceph::make_message<MOSDOpReply>(req.get(), aggregate_result, 11,
      acktype, false);
  response->set_reply_versions(replay, user);
  // Explicit native response values are wire oracles, not live OSD evidence.
  for (auto& op : outputs) op.indata.clear();
  response->claim_ops(outputs);
  emit(root, name, *response);
  std::vector<OSDOp> encoded_ops;
  response->claim_ops(encoded_ops);  // Extract encoded ops; never re-encode.
  auto decoded = ceph::make_message<MOSDOpReply>();
  decoded->set_header(response->get_header());
  ceph::buffer::list payload(response->get_payload());
  decoded->set_payload(payload);
  decoded->set_data(response->get_data());
  decoded->decode_payload();
  if (decoded->get_result() != aggregate_result || decoded->get_tid() != 77)
    throw std::runtime_error("native reply decoder changed result or TID");
  std::vector<OSDOp> decoded_ops;
  decoded->claim_ops(decoded_ops);
  verify_operations(encoded_ops, decoded_ops, true);
  write_decoder_receipt(root, name, decoded_ops, true);
}
}  // namespace

int main(int argc, char** argv) {
 try {
  if (argc != 2) throw std::runtime_error("usage: native-checksum-encoder OUTPUT_DIR");
  const std::filesystem::path root(argv[1]);
  std::filesystem::create_directories(root);
  for (const auto& [type, algorithm] : std::vector<std::pair<uint8_t, std::string>>{
       {CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C, "crc32c"},
       {CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH32, "xxhash32"},
       {CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH64, "xxhash64"}}) {
  const char* selected = std::getenv("CEPH_CHECKSUM_ALGORITHM");
  if (!selected || algorithm != selected) continue;
  auto req = request(all_operations(type));
  const auto request_name = "checksum-native-request-v6-" + algorithm;
  emit(root, request_name, *req);
  decode_request(root, request_name, *req);
  for (const auto& name : {"success", "trimmed", "eof", "unaligned"}) {
   auto input = all_operations(type), output = input;
   int result = 0;
   if (std::string(name) == "unaligned") {
    output[0].op.checksum.length = 6;
    result = -EINVAL;
   } else if (std::string(name) != "eof") {
    bool trimmed = std::string(name) == "trimmed";
    if (trimmed) output[0].op.checksum.length = 4;
    output[0].outdata = checksums(type, trimmed);
   }
   output[0].rval = result;
   reply(root, std::string("checksum-native-reply-v6-") +
         (algorithm == "crc32c" ? "" : algorithm + "-") + name, input, output,
         result, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, eversion_t(), 19);
  }
  }
  return 0;
 } catch (const std::exception& error) { std::cerr << error.what() << "\n"; return 1; }
}
