// Development-only direct native OMAP_CMP payload encoder; never a product dependency.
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
#include <vector>

#include "native_vector.h"

namespace {
constexpr uint64_t features = native_policy::OSDFeatures;

const std::string nul_key("\x00", 1);
const std::string binary_key("b\x80", 2);
const std::string binary_value("\x00\xff" "A\n", 4);

ceph::buffer::list value(const std::string& bytes) {
  ceph::buffer::list result;
  result.append(bytes);
  return result;
}

using Assertions = std::map<std::string, std::pair<ceph::buffer::list, int>>;

// The pinned Objecter has (const std::map&, int*) and (bufferlist&&, int*)
// overloads. A named std::map lvalue and a typed null output select the map
// builder without relying on braced-list or nullptr overload resolution.
void omap_cmp(ObjectOperation& operation, const Assertions& assertions) {
  operation.omap_cmp(assertions, static_cast<int*>(nullptr));
}

std::vector<OSDOp> operations(ObjectOperation&& operation) {
  std::vector<OSDOp> result(operation.ops.begin(), operation.ops.end());
  for (auto& op : result) op.rval = 0;
  return result;
}

// Compare-before-write: OMAP_CMP precedes the staged SETVALS. Empty key and
// value, NUL key, binary key/value and all three admitted operators are
// explicit native std::map members, not Go-supplied encodings.
std::vector<OSDOp> all_operations() {
  ObjectOperation operation;
  const Assertions assertions{
      {std::string(), {value(""), CEPH_OSD_CMPXATTR_OP_EQ}},
      {nul_key, {value("\x80"), CEPH_OSD_CMPXATTR_OP_LT}},
      {binary_key, {value(binary_value), CEPH_OSD_CMPXATTR_OP_GT}},
      {"z", {value("Z"), CEPH_OSD_CMPXATTR_OP_EQ}}};
  omap_cmp(operation, assertions);
  operation.omap_set(std::map<std::string, ceph::buffer::list>{{"k", value("v")}});
  return operations(std::move(operation));
}

constexpr auto write_decoder_receipt =
    native_vector::write_decoder_receipt<native_vector::Fields::omap>;

ceph::ref_t<MOSDOp> request(std::vector<OSDOp> ops) {
  const hobject_t object(object_t("omap-cmp-codec"), "route-key", CEPH_NOSNAP,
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

constexpr native_vector::OperationCodec codec{features, emit, write_decoder_receipt};
}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: native-omap-cmp-encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    std::filesystem::create_directories(root);
    auto req = request(all_operations());
    emit(root, "omap-cmp-native-request-v6-all", *req);
    codec.decode_request(root, "omap-cmp-native-request-v6-all", *req);

    auto input = all_operations();
    auto output = input;
    codec.reply(root, "omap-cmp-native-reply-v6-success", request(input), output, 0,
          CEPH_OSD_FLAG_ONDISK);

    // A failed assertion stops the vector: the comparison carries -ECANCELED
    // and the unexecuted SETVALS keeps result 0. Pinned PrimaryLogPG adds
    // ACK|ONDISK to refused vectors (complete_read_ctx and update_log_only).
    auto canceled_output = input;
    canceled_output[0].rval = -ECANCELED;
    codec.reply(root, "omap-cmp-native-reply-v6-canceled", request(input), canceled_output,
          -ECANCELED, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);

    ObjectOperation failok;
    const Assertions failok_assertions{{"k", {value("x"), CEPH_OSD_CMPXATTR_OP_EQ}}};
    omap_cmp(failok, failok_assertions);
    failok.set_last_op_flags(CEPH_OSD_OP_FLAG_FAILOK);
    failok.omap_set(std::map<std::string, ceph::buffer::list>{{"k", value("v")}});
    auto failok_input = operations(std::move(failok));
    auto failok_output = failok_input;
    failok_output[0].rval = -ECANCELED;
    codec.reply(root, "omap-cmp-native-reply-v6-failok", request(failok_input), failok_output,
          0, CEPH_OSD_FLAG_ONDISK);

    ObjectOperation missing;
    const Assertions missing_assertions{{"k", {value(""), CEPH_OSD_CMPXATTR_OP_EQ}}};
    omap_cmp(missing, missing_assertions);
    auto missing_input = operations(std::move(missing));
    auto missing_output = missing_input;
    missing_output[0].rval = -ENOENT;
    codec.reply(root, "omap-cmp-native-reply-v6-enoent", request(missing_input), missing_output,
          -ENOENT, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK);
    return 0;
  } catch (const std::exception& error) {
    std::cerr << error.what() << "\n";
    return 1;
  }
}
