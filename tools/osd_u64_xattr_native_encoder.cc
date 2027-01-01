// Development-only direct native U64 CMPXATTR payload encoder; never a product dependency.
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

ceph::buffer::list value(const std::string& bytes) {
 ceph::buffer::list out; out.append(bytes); return out;
}
std::vector<OSDOp> numeric_operations(bool write) {
 ObjectOperation op;
 ceph::buffer::list operand;
 encode(uint64_t(0xfedcba9876543210ULL), operand);
 op.add_xattr_cmp(CEPH_OSD_OP_CMPXATTR, "number", CEPH_OSD_CMPXATTR_OP_GT,
                  CEPH_OSD_CMPXATTR_MODE_U64, operand);
 if (write) op.setxattr("marker", value("v"));
 std::vector<OSDOp> result(op.ops.begin(),op.ops.end());
 for (auto& item : result) item.rval=0;
 return result;
}

constexpr auto write_decoder_receipt =
    native_vector::write_decoder_receipt<native_vector::Fields::xattr>;

ceph::ref_t<MOSDOp> request(std::vector<OSDOp> ops, bool write) {
  const hobject_t object(object_t("u64-xattr-codec"), "route-key", CEPH_NOSNAP,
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
  req->set_mtime(write ? utime_t(1700000000, 123456789) : utime_t());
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
  if(argc!=2) throw std::runtime_error("usage: native-u64-xattr-encoder OUTPUT_DIR");
  const std::filesystem::path root(argv[1]);std::filesystem::create_directories(root);
  for (bool write : {false,true}) {
   auto req=request(numeric_operations(write),write);
   const std::string name=write ? "u64-xattr-native-request-v6-write" : "u64-xattr-native-request-v6-read";
   emit(root,name,*req);codec.decode_request(root,name,*req);
  }
  for (const auto& [name,result] : std::vector<std::pair<std::string,int>>{{"true",1},{"false",-ECANCELED},{"invalid",-EINVAL}}) {
   auto input=numeric_operations(false),output=input;output[0].rval=result;
   codec.reply(root,"u64-xattr-native-reply-v6-"+name,request(input, false),output,result);
  }
  return 0;
 } catch(const std::exception& e){std::cerr<<e.what()<<"\n";return 1;}
}
