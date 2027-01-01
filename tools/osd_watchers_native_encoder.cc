// Development-only direct native LIST_WATCHERS payload encoder; never a product dependency.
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

std::vector<OSDOp> all_operations() {
 ObjectOperation op;
 op.list_watchers(static_cast<std::list<obj_watch_t>*>(nullptr), nullptr);
 std::vector<OSDOp> result(op.ops.begin(), op.ops.end());
 for (auto& item : result) item.rval = 0;
 return result;
}

ceph::buffer::list listing(bool populated) {
 obj_list_watch_response_t response;
 if (populated) {
  entity_addr_t v4, v6;
  if (!v4.parse("v2:192.0.2.1:6800/1000") || !v6.parse("v2:[2001:db8::2]:6801/1001")) throw std::runtime_error("address parse");
  response.entries.emplace_back(entity_name_t::CLIENT(42), 10, 30, v4);
  response.entries.emplace_back(entity_name_t::CLIENT(43), 0xffffffffffffffffULL, 61, v6);
 }
 ceph::buffer::list encoded;
 response.encode(encoded, features);
 obj_list_watch_response_t decoded;
 auto p = encoded.cbegin();
 decoded.decode(p);
 if (!p.end() || decoded.entries.size() != response.entries.size()) throw std::runtime_error("native listing decode");
 auto left = response.entries.begin();
 for (const auto& right : decoded.entries) {
  if (left->name != right.name || left->cookie != right.cookie || left->timeout_seconds != right.timeout_seconds || left->addr != right.addr) throw std::runtime_error("native watcher differs");
  ++left;
 }
 return encoded;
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

// LIST_WATCHERS derives READ mode from the native opcode.
ceph::ref_t<MOSDOp> request(std::vector<OSDOp> ops) {
  const hobject_t object(object_t("watchers-codec"), "route-key", CEPH_NOSNAP,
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
  if (argc != 2) throw std::runtime_error("usage: native-watchers-encoder OUTPUT_DIR");
  const std::filesystem::path root(argv[1]);
  std::filesystem::create_directories(root);
  auto req = request(all_operations());
  emit(root, "watchers-native-request-v6-list", *req);
  decode_request(root, "watchers-native-request-v6-list", *req);
  for (const auto& name : {"populated", "empty", "enoent", "eacces"}) {
   auto input = all_operations(), output = input;
   int result = 0;
   if (std::string(name) == "enoent") result = -ENOENT;
   else if (std::string(name) == "eacces") result = -EACCES;
   else output[0].outdata = listing(std::string(name) == "populated");
   output[0].rval = result;
   reply(root, std::string("watchers-native-reply-v6-") + name, input, output,
         result, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, eversion_t(), 19);
  }
  return 0;
 } catch (const std::exception& error) { std::cerr << error.what() << "\n"; return 1; }
}
