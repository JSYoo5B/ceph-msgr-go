// Development-only direct native MOSDOpReply v8 payload encoder; never a product dependency.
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
constexpr uint64_t features = native_policy::replicatedPGReplyV8Features;

ceph::buffer::list value(const std::string& bytes) {
  ceph::buffer::list result;
  result.append(bytes);
  return result;
}

std::vector<OSDOp> all_operations(bool mutation=false) {
 ObjectOperation op;
 if (mutation) {
#if MSGR_CEPH_RELEASE == 17
  auto data = value("abc");
  op.write_full(data);
#else
  op.write_full(value("abc"));
#endif
 }
 else {
  op.stat(nullptr,static_cast<ceph::real_time*>(nullptr),static_cast<int*>(nullptr));
  op.read(2,5,nullptr,nullptr,nullptr);
 }
 std::vector<OSDOp> result(op.ops.begin(),op.ops.end());
 for (auto& item:result) item.rval=0;
 return result;
}

using native_vector::verify_operations;

constexpr auto write_decoder_receipt =
    native_vector::write_decoder_receipt<native_vector::Fields::extent>;

// Combine READ and WRITE flags from the native modes of all operations.
ceph::ref_t<MOSDOp> request(std::vector<OSDOp> ops) {
  const hobject_t object(object_t("reply-v8-codec"), "route-key", CEPH_NOSNAP,
                         0x11223344, 7, "tenant");
  spg_t pg(pg_t(0x44, 7));
  int request_flags = CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC;
  for (const auto& op : ops) {
    if (ceph_osd_op_mode_read(op.op.op)) request_flags |= CEPH_OSD_FLAG_READ;
    if (ceph_osd_op_mode_modify(op.op.op)) request_flags |= CEPH_OSD_FLAG_WRITE;
  }

  auto req = ceph::make_message<MOSDOp>(1, 77, object, pg, 11,
                                      request_flags, features);
  req->set_retry_attempt(0);
  // Use a fixed zero mtime for both reads and writes.
  req->set_mtime(utime_t());
  req->set_snap_seq(snapid_t(0));
  req->set_snaps({});
  req->ops = std::move(ops);
  return req;
}

void emit(const std::filesystem::path& root, const std::string& name,
          Message& message) {
  native_vector::emit(root, name, message, features, 8);
}

void reply(const std::filesystem::path& root, const std::string& name,
           std::vector<OSDOp> input, std::vector<OSDOp> outputs,
           int aggregate_result, int acktype, bool redirected) {
  auto req=request(std::move(input));
  req->encode_payload(features);
  if (req->get_header().version != 8) throw std::runtime_error("native request selected non-v8 encoding");
  auto response=ceph::make_message<MOSDOpReply>(req.get(),aggregate_result,12,acktype,false);
  const eversion_t replay(8,91);
  response->set_reply_versions(replay,13);
  if (redirected) {
    object_locator_t locator(9,"redirect-namespace","redirect-key");
    response->set_redirect(request_redirect_t(locator,"redirect-object"));
  }
  for (auto& op:outputs) op.indata.clear();
  response->claim_ops(outputs);
  emit(root,name,*response);
  std::vector<OSDOp> encoded_ops; response->claim_ops(encoded_ops);
  auto decoded=ceph::make_message<MOSDOpReply>(); decoded->set_header(response->get_header());
  ceph::buffer::list payload(response->get_payload()); decoded->set_payload(payload); decoded->set_data(response->get_data()); decoded->decode_payload();
  if (decoded->get_result()!=aggregate_result || decoded->get_tid()!=77 || decoded->get_oid()!=object_t("reply-v8-codec") || decoded->get_pg()!=pg_t(0x44,7) || decoded->get_map_epoch()!=12 || decoded->get_retry_attempt()!=0 || decoded->get_replay_version()!=replay || decoded->get_user_version()!=13 || decoded->get_flags()!=response->get_flags() || decoded->is_redirect_reply()!=redirected) throw std::runtime_error("native reply v8 decoder changed identity/flags/status/versions");
  object_locator_t before,after; std::string before_object,after_object;
  response->get_redirect().combine_with_locator(before,before_object);
  decoded->get_redirect().combine_with_locator(after,after_object);
  if (before!=after || before_object!=after_object) throw std::runtime_error("native conditional redirect changed");
  std::vector<OSDOp> decoded_ops; decoded->claim_ops(decoded_ops);
  verify_operations(encoded_ops,decoded_ops,true);
  write_decoder_receipt(root,name,decoded_ops,true);
}
} // namespace

int main(int argc,char** argv) {
 try {
  if (argc!=2) throw std::runtime_error("usage: native-reply-v8-encoder OUTPUT_DIR");
  const std::filesystem::path root(argv[1]);std::filesystem::create_directories(root);
  for (const std::string name:{"success","enoent","unknown-error","mutation-ack","redirect"}) {
   const bool mutation=name=="mutation-ack",redirected=name=="redirect";
   auto input=all_operations(mutation),output=input;
   int result=0;
   if (name=="enoent") result=-ENOENT;
   if (name=="unknown-error") result=-12345;
   if (!mutation && result==0 && !redirected) {
    ceph::buffer::list stat; encode(uint64_t(7),stat); encode(utime_t(1700000000,123456789),stat);
    output[0].outdata=stat; output[1].outdata=value(std::string("\0\xff" "a\0b",5));
   } else if (result<0) output[0].rval=result;
   reply(root,"reply-v8-native-"+name,input,output,result,
         mutation ? CEPH_OSD_FLAG_ACK : CEPH_OSD_FLAG_ACK|CEPH_OSD_FLAG_ONDISK,redirected);
  }
  return 0;
 } catch(const std::exception& error){std::cerr<<error.what()<<"\n";return 1;}
}
