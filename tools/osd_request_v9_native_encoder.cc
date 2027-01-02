// Development-only direct native MOSDOp v9 payload encoder; never a product dependency.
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
#ifdef HAVE_JAEGER
#error "This closed native oracle requires the official SDK WITH_JAEGER=OFF configuration"
#endif
constexpr uint64_t features = native_policy::replicatedPGReplyV8Features | CEPH_FEATUREMASK_SERVER_SQUID;
static_assert(features == native_policy::replicatedPGRequestV9Features);
constexpr size_t otel_offset = 87;
const std::string empty_otel("\x01\x01\x01\x00\x00\x00\x00",7);

ceph::buffer::list value(const std::string& bytes) {
  ceph::buffer::list result;
  result.append(bytes);
  return result;
}

using native_vector::hex;

using native_vector::verify_operations;

constexpr auto write_decoder_receipt =
    native_vector::write_decoder_receipt<native_vector::Fields::extent>;

ceph::ref_t<MOSDOp> request(const std::string& kind) {
 ObjectOperation op;
 const bool writes = kind == "mutation" || kind == "snapshot";
 if (kind == "ec") { op.read(2, 4, nullptr, nullptr, nullptr); }
 else if (kind == "read") { op.stat(nullptr, nullptr, nullptr); op.read(2, 4, nullptr, nullptr, nullptr); }
 else if (kind == "mutation") { op.create(true); auto data = value(std::string("\x00\xff" "A\n",4)); op.write(2, data); }
 else if (kind == "snapshot") { auto data = value("snap"); op.write_full(data); }
 else if (kind == "checksum") { ceph::buffer::list seed; encode(uint32_t(0xffffffffU),seed); op.checksum(CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C,seed,2,8,4,static_cast<ceph::buffer::list*>(nullptr),nullptr,nullptr); }
 else if (kind == "pgnls") { ceph::buffer::list filter; op.pg_nls(2,filter,hobject_t(),9); }
 else throw std::runtime_error("unknown closed v9 vector");
 const bool listing=kind=="pgnls";
 const hobject_t object(object_t(listing?"":"v9-codec"),listing?"":"route-key",CEPH_NOSNAP,
                        listing?0x44:0x11223344,7,"tenant");
 spg_t pg(pg_t(0x44,7),shard_id_t(kind == "ec" ? 2 : -1));
 int flags=CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC;
 flags |= writes ? CEPH_OSD_FLAG_WRITE : CEPH_OSD_FLAG_READ;
 if (kind == "snapshot") flags |= CEPH_OSD_FLAG_ORDERSNAP;
 if (listing) flags |= CEPH_OSD_FLAG_PGOP;
 auto req=ceph::make_message<MOSDOp>(kind == "snapshot" ? 99 : 1,77,object,pg,11,flags,features);
 req->set_retry_attempt(0);
 req->set_mtime(writes ? utime_t(1700000000,123456789) : utime_t());
 req->set_snap_seq(snapid_t(kind == "snapshot" ? 7 : 0));
 req->set_snaps(kind == "snapshot" ? std::vector<snapid_t>{7,5,2} : std::vector<snapid_t>{});
 req->ops.assign(op.ops.begin(),op.ops.end());
 for (auto& item : req->ops) item.rval=0;
 return req;
}

void emit(const std::filesystem::path& root, const std::string& name,
          Message& message) {
  if (message.get_payload().length() != 0 || message.get_data().length() != 0)
    throw std::runtime_error("encoder input must have empty front and data");
  // Canonical Message::encode starts with a fresh empty native object and
  // dispatches MOSDOp::encode_payload using the actual feature mask itself.
  // No decoded payload, direct pre-encoding or header-version override is used.
  if (message.otel_trace.IsValid()) throw std::runtime_error("native trace unexpectedly valid");
  message.set_seq(1);
  message.set_priority(CEPH_MSG_PRIO_DEFAULT);
  message.encode(features, MSG_CRC_ALL, true);
  if (message.get_header().type!=42 || message.get_header().version!=9 || message.get_header().compat_version!=3)
    throw std::runtime_error("canonical native encoder did not select Type42/v9/compat3");
  const auto front=message.get_payload().to_str();
  if(front.size()<otel_offset+7 || front.substr(otel_offset,7)!=empty_otel || front.substr(otel_offset-24,24)!=std::string(24,'\0'))
    throw std::runtime_error("fresh native v9 did not encode empty trace and seven-byte invalid OTEL");
  native_vector::project(root, name, message);
}

void decode_request(const std::filesystem::path& root,const std::string& name,const MOSDOp& source) {
 auto decoded=ceph::make_message<MOSDOp>();
 decoded->set_header(source.get_header());
 ceph::buffer::list payload(source.get_payload());decoded->set_payload(payload);decoded->set_data(source.get_data());
 decoded->decode_payload();
 if(decoded->otel_trace.IsValid())throw std::runtime_error("fresh partial native decoder made empty OTEL valid");
 if(!decoded->finish_decode() || decoded->finish_decode())throw std::runtime_error("native two-stage decode state differs");
 verify_operations(source.ops,decoded->ops,false);
 const auto expected=source.get_object_locator(),actual=decoded->get_object_locator();
 if(source.get_spg()!=decoded->get_spg() || source.get_hobj()!=decoded->get_hobj() || source.get_client_inc()!=decoded->get_client_inc() || decoded->get_reqid().inc!=static_cast<int32_t>(source.get_client_inc()) || decoded->get_reqid().tid!=77 || source.get_mtime()!=decoded->get_mtime() || source.get_snap_seq()!=decoded->get_snap_seq() || source.get_snaps()!=decoded->get_snaps() || decoded->get_features()!=features || source.get_flags()!=decoded->get_flags() || expected.pool!=actual.pool || expected.hash!=actual.hash || expected.key!=actual.key || expected.nspace!=actual.nspace)
  throw std::runtime_error("v9 native decoder changed request/routing/snapshot/mtime/features");
 write_decoder_receipt(root,name,decoded->ops,false);
 std::ofstream out(root/(name+".decoded-routing.json"));out.exceptions(std::ios::failbit|std::ios::badbit);
 out<<"{\"pool\":"<<decoded->get_spg().pool()<<",\"seed\":"<<decoded->get_spg().ps()
    <<",\"shard\":"<<static_cast<int>(decoded->get_spg().shard)<<",\"raw_hash\":"<<decoded->get_hobj().get_hash()
    <<",\"client_inc\":"<<decoded->get_client_inc()<<",\"reqid_inc\":"<<decoded->get_reqid().inc
    <<",\"reqid_tid\":"<<decoded->get_reqid().tid<<",\"features\":"<<decoded->get_features()
    <<",\"epoch\":"<<decoded->get_map_epoch()<<",\"flags\":"<<decoded->get_flags()
    <<",\"locator_hash\":"<<actual.hash<<",\"object_hex\":\""<<hex(decoded->get_oid().name)<<"\",\"key_hex\":\""<<hex(actual.key)
    <<"\",\"namespace_hex\":\""<<hex(actual.nspace)<<"\",\"snap\":"<<decoded->get_snapid().val
    <<",\"snap_seq\":"<<decoded->get_snap_seq().val<<",\"snaps\":[";
 for(size_t i=0;i<decoded->get_snaps().size();++i){if(i)out<<",";out<<decoded->get_snaps()[i].val;}
 out<<"],\"mtime_seconds\":"<<decoded->get_mtime().sec()<<",\"mtime_nanoseconds\":"<<decoded->get_mtime().nsec()
    <<",\"otel_valid\":false,\"empty_otel_hex\":\""<<hex(empty_otel)<<"\",\"legacy_trace_zero\":true,\"finish_decode_performed\":true,\"second_finish_decode_needed\":false}\n";
 // This separately decoded object is never passed to any encoder.
}

void verify_feature_selection(const std::filesystem::path& root) {
 auto control=request("read");
 control->encode(features & ~CEPH_FEATURE_SERVER_SQUID,MSG_CRC_ALL,true);
 if(control->get_header().version!=8||control->empty_payload()||control->otel_trace.IsValid())throw std::runtime_error("canonical SERVER_SQUID selection control failed");
 std::ofstream out(root/"native-feature-selection.json");out.exceptions(std::ios::failbit|std::ios::badbit);
 out<<"{\"canonical_message_encode\":true,\"features\":"<<features<<",\"without_server_squid_features\":"<<(features & ~CEPH_FEATURE_SERVER_SQUID)
    <<",\"without_server_squid_version\":8,\"with_server_squid_version\":9,\"have_jaeger\":false,\"empty_otel_hex\":\""<<hex(empty_otel)<<"\"}\n";
}
} // namespace

int main(int argc,char** argv) {
 try {
  const bool ec = argc == 3 && std::string_view(argv[2]) == "--ec";
  if (argc != 2 && !ec) throw std::runtime_error("usage: native-v9-encoder OUTPUT_DIR [--ec]");
  const std::filesystem::path root(argv[1]); std::filesystem::create_directories(root);
  verify_feature_selection(root);
  for (const auto& kind : {"read","mutation","snapshot","checksum","pgnls","ec"}) {
   if ((std::string_view(kind) == "ec") != ec) continue;
   const std::string name=std::string("request-v9-native-")+kind;
   auto req=request(kind); emit(root,name,*req); decode_request(root,name,*req);
  }
  return 0;
 } catch (const std::exception& error) { std::cerr << error.what() << "\n"; return 1; }
}
