// Development-only direct native PGNLS v8 request/v6 reply payload encoder; never a product dependency.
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
constexpr uint64_t features = native_policy::replicatedPGV8Features;

ceph::buffer::list value(const std::string& bytes) {
  ceph::buffer::list result;
  result.append(bytes);
  return result;
}

std::vector<OSDOp> all_operations() {
 ObjectOperation op;
 ceph::buffer::list filter;
 op.pg_nls(2, filter, hobject_t(), 9);
 std::vector<OSDOp> result(op.ops.begin(), op.ops.end());
 for (auto& item : result) item.rval = 0;
 return result;
}

ceph::buffer::list listing(bool populated) {
 pg_nls_response_t response;
 response.handle = hobject_t(object_t("last"), "route", CEPH_NOSNAP, 0x11223344, 7, "tenant");
 if (populated) {
  response.entries.emplace_back("tenant", "one", "");
  response.entries.emplace_back("tenant", "two", "route");
 }
 ceph::buffer::list encoded;
 response.encode(encoded);
 pg_nls_response_t decoded;
 auto p = encoded.cbegin(); decoded.decode(p);
 if (!p.end() || decoded.entries.size() != response.entries.size() || decoded.handle != response.handle) throw std::runtime_error("native PGNLS decode");
 for (size_t i=0;i<decoded.entries.size();++i) {
  if (decoded.entries[i].nspace != response.entries[i].nspace || decoded.entries[i].oid != response.entries[i].oid || decoded.entries[i].locator != response.entries[i].locator) throw std::runtime_error("native PGNLS entry differs");
 }
 return encoded;
}

using native_vector::verify_operations;

constexpr auto write_decoder_receipt =
    native_vector::write_decoder_receipt<native_vector::Fields::extent>;

// PGNLS derives READ mode from the native opcode.
ceph::ref_t<MOSDOp> request(std::vector<OSDOp> ops) {
  const hobject_t object(object_t(""), "", CEPH_NOSNAP,
                         0x44, 7, "tenant");
  spg_t pg(pg_t(0x44, 7));
  int request_flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC | CEPH_OSD_FLAG_PGOP;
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
  native_vector::emit(root, name, message, features, message.get_type() == 42 ? 8 : 6);
}

void decode_request(const std::filesystem::path& root, const std::string& name,
                    const MOSDOp& source) {
  auto decoded = ceph::make_message<MOSDOp>();
  decoded->set_header(source.get_header());
  ceph::buffer::list payload(source.get_payload());
  decoded->set_payload(payload);
  decoded->set_data(source.get_data());
  decoded->decode_payload();
  if (!decoded->finish_decode()) throw std::runtime_error("PGNLS v8 final decode missing");
  if (source.get_spg() != decoded->get_spg() || source.get_hobj() != decoded->get_hobj() || decoded->get_client_inc() != 1 || decoded->get_reqid().inc != 1 || decoded->get_reqid().tid != 77 || decoded->get_object_locator().hash != 0x44) throw std::runtime_error("PGNLS v8 identity or locator changed");
  std::ofstream routing(root / (name + ".decoded-routing.json"));
  routing << "{\"pool\":" << decoded->get_spg().pool() << ",\"seed\":" << decoded->get_spg().ps()
          << ",\"shard\":" << static_cast<int>(decoded->get_spg().shard) << ",\"raw_hash\":" << decoded->get_hobj().get_hash()
          << ",\"client_inc\":" << decoded->get_client_inc() << ",\"reqid_inc\":" << decoded->get_reqid().inc << "}\n";
  verify_operations(source.ops, decoded->ops, false);
  write_decoder_receipt(root, name, decoded->ops, false);
  // This separately decoded object is never passed to an encoder.
}

constexpr native_vector::OperationCodec codec{features, emit, write_decoder_receipt};
}  // namespace

int main(int argc, char** argv) {
 try {
  if (argc != 2) throw std::runtime_error("usage: native-pg-list-encoder OUTPUT_DIR");
  const std::filesystem::path root(argv[1]);
  std::filesystem::create_directories(root);
  auto req = request(all_operations());
  emit(root, "pg-list-v8-native-request-v8-list", *req);
  decode_request(root, "pg-list-v8-native-request-v8-list", *req);
  for (const auto& name : {"populated", "empty-end", "einval", "eacces"}) {
   auto input = all_operations(), output = input;
   int result = 0;
   if (std::string(name) == "einval") result = -EINVAL;
   else if (std::string(name) == "eacces") result = -EACCES;
   else {
    output[0].outdata = listing(std::string(name) == "populated");
    if (std::string(name) == "empty-end") result = 1;
   }
   output[0].rval = result < 0 ? result : 0;
   codec.reply(root, std::string("pg-list-v8-native-reply-v6-") + name, request(input), output,
         result, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, eversion_t(), 19);
  }
  return 0;
 } catch (const std::exception& error) { std::cerr << error.what() << "\n"; return 1; }
}
