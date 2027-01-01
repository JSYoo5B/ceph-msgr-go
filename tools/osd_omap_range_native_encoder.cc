// Development-only direct native OMAPRMKEYRANGE payload encoder; never a product dependency.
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

const std::string binary_begin("b\x00", 2);
const std::string binary_end("c\xff", 2);
const std::string high_end("\xff", 1);

ceph::buffer::list value(const std::string& bytes) {
  ceph::buffer::list result;
  result.append(bytes);
  return result;
}

// The pinned Objecter has a single omap_rm_range(std::string_view,
// std::string_view) builder. Length-aware std::string endpoints keep embedded
// NUL and high bytes; the native builder encodes begin then end.
void omap_rm_range(ObjectOperation& operation, const std::string& begin,
                   const std::string& end) {
  operation.omap_rm_range(std::string_view(begin), std::string_view(end));
}

std::vector<OSDOp> operations(ObjectOperation&& operation) {
  std::vector<OSDOp> result(operation.ops.begin(), operation.ops.end());
  for (auto& op : result) op.rval = 0;
  return result;
}

// Binary begin/end with an embedded NUL and a high byte, an empty [empty,
// empty) range carrying FAILOK, and an empty begin with a single high-byte end.
// Every endpoint is an explicit native string, not a Go-supplied encoding.
std::vector<OSDOp> all_operations() {
  ObjectOperation operation;
  omap_rm_range(operation, binary_begin, binary_end);
  omap_rm_range(operation, std::string(), std::string());
  operation.set_last_op_flags(CEPH_OSD_OP_FLAG_FAILOK);
  omap_rm_range(operation, std::string(), high_end);
  return operations(std::move(operation));
}

std::vector<OSDOp> single_range() {
  ObjectOperation operation;
  omap_rm_range(operation, "a", "b");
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
        << ",\"offset\":" << uint64_t(op.op.extent.offset)
        << ",\"input_len\":" << uint64_t(op.op.extent.length)
        << ",\"payload_len\":" << uint32_t(op.op.payload_len)
        << ",\"union_hex\":\"" << hex(std::string(packed + 6, 28))
        << "\",\"indata_hex\":\"" << hex(op.indata.to_str())
        << "\",\"outdata_hex\":\"" << hex(op.outdata.to_str()) << "\"";
    if (reply) out << ",\"result\":" << int(op.rval);
    out << "}";
  }
  out << "]\n";
}

ceph::ref_t<MOSDOp> request(std::vector<OSDOp> ops) {
  const hobject_t object(object_t("omap-range-codec"), "route-key", CEPH_NOSNAP,
                         0x11223344, 7, "tenant");
  spg_t pg(pg_t(0x11223344, 7));
  int request_flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC;
  for (const auto& op : ops) {
    if (ceph_osd_op_mode_read(op.op.op)) request_flags |= CEPH_OSD_FLAG_READ;
    if (ceph_osd_op_mode_modify(op.op.op)) request_flags |= CEPH_OSD_FLAG_WRITE;
  }
  auto req = ceph::make_message<MOSDOp>(1, 77, object, pg, 11,
                                      request_flags, features);
  req->set_retry_attempt(0);
  // Explicit caller mtime for mutation vectors; read-only vectors use zero.
  req->set_mtime((request_flags & CEPH_OSD_FLAG_WRITE) ? utime_t(1700000000, 5) : utime_t());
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
           int aggregate_result, int acktype) {
  auto req = request(std::move(input));
  req->encode_payload(features);
  // Public constructor keeps request mode bits and replaces only completion
  // flags. The acktype is an explicit logical input of each vector.
  auto response = ceph::make_message<MOSDOpReply>(req.get(), aggregate_result, 11,
      acktype, false);
  response->set_reply_versions(eversion_t(11, 20), 19);
  // Public claim_ops supplies explicit logical per-op results. OMAPRMKEYRANGE
  // and SETVALS carry no output. No live server range removal, execution,
  // staging, durability or pool-type refusal is established here.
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
    if (argc != 2) throw std::runtime_error("usage: native-omap-range-encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    std::filesystem::create_directories(root);
    auto req = request(all_operations());
    emit(root, "omap-range-native-request-v6-all", *req);
    decode_request(root, "omap-range-native-request-v6-all", *req);

    auto input = all_operations();
    auto output = input;
    reply(root, "omap-range-native-reply-v6-success", input, output, 0,
          CEPH_OSD_FLAG_ONDISK);

    // A refused write vector: pinned PrimaryLogPG prepare_transaction sets
    // update_log_only for a failed may_write vector and execute_ctx adds
    // ACK|ONDISK before record_write_error. The handler's !obs.exists or
    // whiteout check yields -ENOENT.
    auto missing_input = single_range();
    auto missing_output = missing_input;
    missing_output[0].rval = -ENOENT;
    reply(root, "omap-range-native-reply-v6-enoent", missing_input, missing_output,
          -ENOENT, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);

    // FAILOK keeps the per-op -ENOENT, resets the running result and lets the
    // following SETVALS commit through the ordinary ONDISK completion.
    ObjectOperation failok;
    omap_rm_range(failok, "a", "b");
    failok.set_last_op_flags(CEPH_OSD_OP_FLAG_FAILOK);
    failok.omap_set(std::map<std::string, ceph::buffer::list>{{"k", value("v")}});
    auto failok_input = operations(std::move(failok));
    auto failok_output = failok_input;
    failok_output[0].rval = -ENOENT;
    reply(root, "omap-range-native-reply-v6-failok", failok_input, failok_output,
          0, CEPH_OSD_FLAG_ONDISK);

    // Logical shape of the !pool.info.supports_omap() (erasure pool) refusal;
    // it takes the same update_log_only ACK|ONDISK path.
    auto unsupported_input = single_range();
    auto unsupported_output = unsupported_input;
    unsupported_output[0].rval = -EOPNOTSUPP;
    reply(root, "omap-range-native-reply-v6-eopnotsupp", unsupported_input,
          unsupported_output, -EOPNOTSUPP, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 1;
  }
}
