// Development-only direct native xattr payload encoder; never a product dependency.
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
#include <map>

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


const std::string binary_name("_raw\xff", 5);
const std::string binary_value("\x00\xff" "A\n", 4);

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

std::vector<OSDOp> all_operations() {
  ObjectOperation operation;
  operation.add_xattr(CEPH_OSD_OP_GETXATTR, std::string_view(binary_name), value(""));
  operation.add_op(CEPH_OSD_OP_GETXATTRS);
  for (uint8_t comparison : {CEPH_OSD_CMPXATTR_OP_EQ, CEPH_OSD_CMPXATTR_OP_NE,
                            CEPH_OSD_CMPXATTR_OP_GT, CEPH_OSD_CMPXATTR_OP_GTE,
                            CEPH_OSD_CMPXATTR_OP_LT, CEPH_OSD_CMPXATTR_OP_LTE}) {
    operation.add_xattr_cmp(CEPH_OSD_OP_CMPXATTR, std::string_view(binary_name),
                           comparison, CEPH_OSD_CMPXATTR_MODE_STRING,
                           value(binary_value));
  }
  operation.set_last_op_flags(CEPH_OSD_OP_FLAG_FAILOK);
  operation.add_xattr(CEPH_OSD_OP_SETXATTR, std::string_view(binary_name), value(binary_value));
  operation.add_xattr(CEPH_OSD_OP_SETXATTR, std::string_view("empty"), value(""));
  operation.add_xattr(CEPH_OSD_OP_RMXATTR, std::string_view("_remove"), value(""));

  return operations(std::move(operation));
}

std::vector<OSDOp> read_operations() {
  ObjectOperation operation;
  operation.add_xattr(CEPH_OSD_OP_GETXATTR, std::string_view(binary_name), value(""));
  operation.add_op(CEPH_OSD_OP_GETXATTRS);
  operation.add_xattr_cmp(CEPH_OSD_OP_CMPXATTR, std::string_view(binary_name),
                         CEPH_OSD_CMPXATTR_OP_EQ, CEPH_OSD_CMPXATTR_MODE_STRING,
                         value(binary_value));
  return operations(std::move(operation));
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
        << ",\"flags\":" << uint32_t(op.op.flags)
        << ",\"name_len\":" << uint32_t(op.op.xattr.name_len)
        << ",\"value_len\":" << uint32_t(op.op.xattr.value_len)
        << ",\"cmp_op\":" << unsigned(op.op.xattr.cmp_op)
        << ",\"cmp_mode\":" << unsigned(op.op.xattr.cmp_mode)
        << ",\"payload_len\":" << uint32_t(op.op.payload_len)
        << ",\"union_hex\":\"" << hex(std::string(packed + 6, 28))
        << "\",\"indata_hex\":\"" << hex(op.indata.to_str())
        << "\",\"outdata_hex\":\"" << hex(op.outdata.to_str()) << "\"";
    if (reply) out << ",\"result\":" << int(op.rval);
    out << "}";
  }
  out << "]\n";
}

ceph::ref_t<MOSDOp> request(std::vector<OSDOp> ops, bool write) {
  const hobject_t object(object_t("xattr-codec"), "route-key", CEPH_NOSNAP,
                         0x11223344, 7, "tenant");
  spg_t pg(pg_t(0x11223344, 7));
  int request_flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC;
  for (const auto& op : ops) {
    if (ceph_osd_op_mode_read(op.op.op)) request_flags |= CEPH_OSD_FLAG_READ;
    if (ceph_osd_op_mode_modify(op.op.op)) request_flags |= CEPH_OSD_FLAG_WRITE;
  }
  if (bool(request_flags & CEPH_OSD_FLAG_WRITE) != write)
    throw std::runtime_error("native opcode mode differs from declared fixture kind");
  auto req = ceph::make_message<MOSDOp>(1, 77, object, pg, 11,
                                      request_flags, features);
  req->set_retry_attempt(0);
  req->set_mtime(utime_t(1700000000, 123456789));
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
           bool write, int aggregate_result) {
  auto req = request(std::move(input), write);
  req->encode_payload(features);
  auto response = ceph::make_message<MOSDOpReply>(req.get(), aggregate_result, 11,
      aggregate_result < 0 ? 0 : CEPH_OSD_FLAG_ACK, false);
  response->set_reply_versions(eversion_t(11, 20), 19);
  // Public native claim_ops supplies explicit server-shaped logical replies.
  // GET value_len and individual results below are inputs, not a live handler
  // execution. merge_osd_op_vector_out_data derives payload_len and data order.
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
    if (argc != 2) throw std::runtime_error("usage: native-xattr-encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    std::filesystem::create_directories(root);
    auto req = request(all_operations(), true);
    emit(root, "xattr-native-request-v6-all", *req);
    decode_request(root, "xattr-native-request-v6-all", *req);

    auto input = read_operations();
    auto output = input;
    output[0].op.xattr.value_len = binary_value.size();
    output[0].outdata = value(binary_value);
    std::map<std::string, ceph::buffer::list, std::less<>> inventory;
    inventory.emplace(binary_name, value(binary_value));
    inventory.emplace("empty", value(""));
    ceph::encode(inventory, output[1].outdata);
    output[2].rval = 1;
    reply(root, "xattr-native-reply-v6-read-mixed", input, output, false, 0);

    auto cmp = input[2];
    cmp.rval = -ECANCELED;
    reply(root, "xattr-native-reply-v6-cmp-false", {input[2]}, {cmp}, false, -ECANCELED);

    auto all = all_operations();
    auto set = all[8];
    set.rval = -EFBIG;
    reply(root, "xattr-native-reply-v6-set-refused", {all[8]}, {set}, true, -EFBIG);
    auto remove = all[10];
    remove.rval = -ENOENT;
    reply(root, "xattr-native-reply-v6-rm-refused", {all[10]}, {remove}, true, -ENOENT);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 1;
  }
}
