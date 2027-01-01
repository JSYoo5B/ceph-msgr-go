// Development-only direct native WATCH/NOTIFY payload encoder; never a product dependency.
// Retained vectors used Ceph 20.2.4, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// Ceph headers/library carry LGPL-2.1 notices. This wrapper only constructs
// public native objects and invokes their encoders; it copies no implementation.
// No decoded front is imported and no socket or network capture is used.
#include "native_features.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MWatchNotify.h"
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

ceph::buffer::list value(const std::string& bytes) {
  ceph::buffer::list result;
  result.append(bytes);
  return result;
}

std::vector<OSDOp> all_operations(const std::string& name) {
 ObjectOperation op;
 if (name == "notify") { auto input=value(std::string("\0hello\xff",7)); ceph::buffer::list in; op.notify(71,1,3,input,&in); }
 else if (name == "ack") { auto input=value(std::string("\0ack\xff",5)); op.notify_ack(99,71,input); }
 else {
  uint8_t action=CEPH_OSD_WATCH_OP_WATCH;
  if (name == "unwatch") action=CEPH_OSD_WATCH_OP_UNWATCH;
  else if (name == "ping") action=CEPH_OSD_WATCH_OP_PING;
  else if (name == "reconnect") action=CEPH_OSD_WATCH_OP_RECONNECT;
  op.watch(71,action,name == "register" ? 37 : 0);
  op.ops[0].op.watch.gen = name == "unwatch" ? 0 : 7;
 }
 std::vector<OSDOp> result(op.ops.begin(),op.ops.end());
 for (auto& item: result) item.rval=0;
 return result;
}

constexpr auto write_decoder_receipt =
    native_vector::write_decoder_receipt<native_vector::Fields::extent>;

// Combine READ and WRITE flags from the native modes of all operations.
ceph::ref_t<MOSDOp> request(std::vector<OSDOp> ops) {
  const hobject_t object(object_t("watch-notify-codec"), "route-key", CEPH_NOSNAP,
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
  // Use a fixed zero mtime for both reads and writes.
  req->set_mtime(utime_t());
  req->set_snap_seq(snapid_t(0));
  req->set_snaps({});
  req->ops = std::move(ops);
  return req;
}

void emit(const std::filesystem::path& root, const std::string& name,
          Message& message) {
  native_vector::emit(root, name, message, features, message.get_type() == CEPH_MSG_WATCH_NOTIFY ? 3 : 6, true);
}

constexpr native_vector::OperationCodec codec{features, emit, write_decoder_receipt};
}  // namespace

int main(int argc, char** argv) {
 try {
  if (argc != 2) throw std::runtime_error("usage: native-watch-notify-encoder OUTPUT_DIR");
  const std::filesystem::path root(argv[1]); std::filesystem::create_directories(root);
  for (const std::string name : {"register", "unwatch", "ping", "reconnect", "notify", "ack"}) {
   auto input=all_operations(name), output=input;
   auto req=request(input);
   emit(root,"watch-notify-native-request-v6-"+name,*req);
   codec.decode_request(root,"watch-notify-native-request-v6-"+name,*req);
   if (name == "notify") encode(uint64_t(99),output[0].outdata);
   codec.reply(root,"watch-notify-native-reply-v6-"+name,request(input),output,0,CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK,eversion_t(),19);
  }
  for (const std::string name : {"notify", "complete", "timeout", "disconnect"}) {
   int opcode=CEPH_WATCH_EVENT_NOTIFY;
   if (name=="disconnect") opcode=CEPH_WATCH_EVENT_DISCONNECT;
   else if (name!="notify") opcode=CEPH_WATCH_EVENT_NOTIFY_COMPLETE;
   ceph::buffer::list payload;
   if (name=="notify") payload=value(std::string("\0hello\xff",7));
   auto message=ceph::make_message<MWatchNotify>(71,0,99,opcode,payload,42);
   if (opcode==CEPH_WATCH_EVENT_NOTIFY_COMPLETE) {
    std::map<std::pair<uint64_t,uint64_t>,ceph::buffer::list> replies;
    replies[{51,81}]=value(std::string("\0ack\xff",5)); replies[{52,82}]=value("");
    std::vector<std::pair<uint64_t,uint64_t>> missed;
    if (name=="timeout") { missed.emplace_back(53,83); message->return_code=-ETIMEDOUT; }
    ceph::buffer::list data; encode(replies,data); encode(missed,data); message->set_data(data);
   }
   message->set_tid(77);
   emit(root,"watch-notify-native-event-v3-"+name,*message);
   auto decoded=ceph::make_message<MWatchNotify>(); decoded->set_header(message->get_header());
   ceph::buffer::list front(message->get_payload()); decoded->set_payload(front); decoded->set_data(message->get_data()); decoded->decode_payload();
   if (decoded->cookie!=71 || decoded->notify_id!=99 || decoded->opcode!=opcode || decoded->bl.to_str()!=payload.to_str() || decoded->return_code!=message->return_code || decoded->notifier_gid!=42 || decoded->get_data().to_str()!=message->get_data().to_str()) throw std::runtime_error("native watch event changed");
   std::ofstream receipt(root / ("watch-notify-native-event-v3-"+name+".decoded-ops.json"));
   receipt << "[]\n";
  }
  return 0;
 } catch (const std::exception& error) { std::cerr<<error.what()<<"\n"; return 1; }
}
