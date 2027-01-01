// Development-only direct native MOSDOp v8 payload encoder; never a product dependency.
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

using native_vector::verify_operations;

constexpr auto write_decoder_receipt =
    native_vector::write_decoder_receipt<native_vector::Fields::extent>;

ceph::ref_t<MOSDOp> request(const std::string& kind) {
 ObjectOperation op;
 const bool writes = kind == "mutation" || kind == "snapshot";
 if (kind == "read") { op.stat(nullptr, nullptr, nullptr); op.read(2, 4, nullptr, nullptr, nullptr); }
 else if (kind == "mutation") { op.create(true); auto data = value(std::string("\x00\xff" "A\n",4)); op.write(2, data); }
 else if (kind == "snapshot") { auto data = value("snap"); op.write_full(data); }
 else if (kind == "checksum") { ceph::buffer::list seed; encode(uint32_t(0xffffffffU),seed); op.checksum(CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C,seed,2,8,4,static_cast<ceph::buffer::list*>(nullptr),nullptr,nullptr); }
 else if (kind == "shard") { op.stat(nullptr, nullptr, nullptr); }
 else throw std::runtime_error("unknown v8 vector");
 const hobject_t object(object_t("v8-codec"), "route-key", kind == "shard" ? 5 : CEPH_NOSNAP,
                        kind == "shard" ? 0xabcdef01 : 0x11223344, 7, "tenant");
 spg_t pg(pg_t(kind == "shard" ? 0x55 : 0x44,7),shard_id_t(kind == "shard" ? 3 : -1));
 int flags=CEPH_OSD_FLAG_ONDISK | CEPH_OSD_FLAG_RETURNVEC;
 flags |= writes ? CEPH_OSD_FLAG_WRITE : CEPH_OSD_FLAG_READ;
 if (kind == "snapshot") flags |= CEPH_OSD_FLAG_ORDERSNAP;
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
  native_vector::emit(root, name, message, features, 8);
}

void decode_request(const std::filesystem::path& root, const std::string& name, const MOSDOp& source) {
 auto decoded=ceph::make_message<MOSDOp>();
 decoded->set_header(source.get_header());
 ceph::buffer::list payload(source.get_payload());
 decoded->set_payload(payload); decoded->set_data(source.get_data());
 decoded->decode_payload();
 if (!decoded->finish_decode()) throw std::runtime_error("v8 partial decoder did not require final stage");
 verify_operations(source.ops,decoded->ops,false);
 if (source.get_spg() != decoded->get_spg() || source.get_hobj() != decoded->get_hobj() || source.get_client_inc() != decoded->get_client_inc() || decoded->get_reqid().inc != static_cast<int32_t>(source.get_client_inc()) || decoded->get_reqid().tid != 77) throw std::runtime_error("v8 native decoder changed actual PG/raw hash/shard/request identity");
 write_decoder_receipt(root,name,decoded->ops,false);
 std::ofstream out(root/(name+".decoded-routing.json"));
 out.exceptions(std::ios::failbit | std::ios::badbit);
 out << "{\"pool\":" << decoded->get_spg().pool() << ",\"seed\":" << decoded->get_spg().ps()
     << ",\"shard\":" << static_cast<int>(decoded->get_spg().shard) << ",\"raw_hash\":" << decoded->get_hobj().get_hash()
     << ",\"client_inc\":" << decoded->get_client_inc() << ",\"reqid_inc\":" << decoded->get_reqid().inc << "}\n";
}
} // namespace

int main(int argc,char** argv) {
 try {
  if (argc != 2) throw std::runtime_error("usage: native-v8-encoder OUTPUT_DIR");
  const std::filesystem::path root(argv[1]); std::filesystem::create_directories(root);
  for (const auto& kind : {"read","mutation","snapshot","checksum","shard"}) {
   const std::string name=std::string("request-v8-native-")+kind;
   auto req=request(kind); emit(root,name,*req); decode_request(root,name,*req);
  }
  return 0;
 } catch (const std::exception& error) { std::cerr << error.what() << "\n"; return 1; }
}
