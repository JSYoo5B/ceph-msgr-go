// Development-only direct native OMAP read payload encoder; never a product dependency.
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



const std::string binary_cursor("a\0\xff", 3);
const std::string binary_prefix("b\0\x80", 3);
const std::string binary_key("b\x80", 2);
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
  // Ordinary std::string overloads are intentional: the pinned optional
  // GETVALS overload has a different prefix expression in its source.
  operation.omap_get_keys(std::string(), 0, nullptr, nullptr, nullptr);
  operation.omap_get_keys(binary_cursor, 2, nullptr, nullptr, nullptr);
  operation.omap_get_vals(binary_cursor, binary_prefix, 2,
                          nullptr, nullptr, nullptr);
  operation.omap_get_vals_by_keys(
      std::set<std::string>{std::string(), binary_cursor, binary_key, "z"},
      nullptr, nullptr);
  return operations(std::move(operation));
}

ceph::buffer::list keys_page(const std::set<std::string>& keys, bool more) {
  ceph::buffer::list encoded;
  ceph::encode(keys, encoded);
  ceph::encode(more, encoded);
  return encoded;
}

ceph::buffer::list values_page(
    const std::map<std::string, ceph::buffer::list>& values, bool more) {
  ceph::buffer::list encoded;
  ceph::encode(values, encoded);
  ceph::encode(more, encoded);
  return encoded;
}

ceph::buffer::list bykeys_values(
    const std::map<std::string, ceph::buffer::list>& values) {
  ceph::buffer::list encoded;
  ceph::encode(values, encoded);  // BYKEYS deliberately has no more suffix.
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
  const hobject_t object(object_t("omap-codec"), "route-key", CEPH_NOSNAP,
                         0x11223344, 7, "tenant");
  spg_t pg(pg_t(0x11223344, 7));
  int request_flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC;
  for (const auto& op : ops) {
    if (ceph_osd_op_mode_read(op.op.op)) request_flags |= CEPH_OSD_FLAG_READ;
    if (ceph_osd_op_mode_modify(op.op.op)) request_flags |= CEPH_OSD_FLAG_WRITE;
  }
  if (request_flags & CEPH_OSD_FLAG_WRITE)
    throw std::runtime_error("OMAP read fixture unexpectedly contains a native write opcode");
  auto req = ceph::make_message<MOSDOp>(1, 77, object, pg, 11,
                                      request_flags, features);
  req->set_retry_attempt(0);
  req->set_mtime(utime_t());  // Read-only fixture uses no mutation mtime.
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
           int aggregate_result) {
  auto req = request(std::move(input));
  req->encode_payload(features);
  auto response = ceph::make_message<MOSDOpReply>(req.get(), aggregate_result, 11,
      aggregate_result < 0 ? 0 : CEPH_OSD_FLAG_ACK, false);
  response->set_reply_versions(eversion_t(11, 20), 19);
  // Public claim_ops supplies explicit logical page responses. Native map/set
  // encoders and the explicit bool below construct each output, not a backend
  // iterator. Native vector merging derives output sizes/order. No live server
  // pagination, filtering, inventory or limit behavior is established here.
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
    if (argc != 2) throw std::runtime_error("usage: native-omap-encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    std::filesystem::create_directories(root);
    auto req = request(all_operations());
    emit(root, "omap-native-request-v6-read-all", *req);
    decode_request(root, "omap-native-request-v6-read-all", *req);

    auto input = all_operations();
    auto output = input;
    output[0].outdata = keys_page({}, true);  // Explicit zero-count page.
    output[1].outdata = keys_page({binary_prefix + "x", binary_prefix + "y"}, true);
    output[2].outdata = values_page({{binary_prefix + "x", value(binary_value)}}, true);
    output[3].outdata = bykeys_values(
        {{binary_cursor, value("")}, {binary_key, value(binary_value)}});
    reply(root, "omap-native-reply-v6-read-mixed", input, output, 0);

    ObjectOperation get_keys;
    get_keys.omap_get_keys(std::string(), 2, nullptr, nullptr, nullptr);
    auto key_input = operations(std::move(get_keys));
    auto key_output = key_input;
    key_output[0].outdata = keys_page({binary_cursor, binary_key}, false);
    reply(root, "omap-native-reply-v6-keys-final", key_input, key_output, 0);

    ObjectOperation get_vals;
    get_vals.omap_get_vals(std::string(), std::string(), 1,
                           nullptr, nullptr, nullptr);
    auto val_input = operations(std::move(get_vals));
    auto val_output = val_input;
    val_output[0].outdata = values_page({}, false);
    reply(root, "omap-native-reply-v6-vals-empty", val_input, val_output, 0);

    ObjectOperation by_keys;
    by_keys.omap_get_vals_by_keys(std::set<std::string>{binary_cursor}, nullptr, nullptr);
    auto bykeys_input = operations(std::move(by_keys));
    auto bykeys_output = bykeys_input;
    bykeys_output[0].outdata = bykeys_values({{binary_cursor, value("")}});
    reply(root, "omap-native-reply-v6-bykeys-empty-value", bykeys_input, bykeys_output, 0);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 1;
  }
}
