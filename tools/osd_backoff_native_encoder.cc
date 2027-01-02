// Development-only native MOSDBackoff encoder and independent decoder.
// Retained vectors used Ceph v20.2.4, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// Native headers/library are LGPL-2.1. This wrapper invokes unmodified native
// encoders on fresh objects; no Ceph implementation or captured bytes copied.
#include "native_vector.h"
#include "native_features.h"
#include "messages/MOSDBackoff.h"
#include "msg/async/frames_v2.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>

namespace {
constexpr uint64_t features = native_policy::OSDFeatures;

void emit(const std::filesystem::path& root, const std::string& name,
          Message& message) {
  native_vector::emit(root, name, message, features, 1);
}

void emit_backoff(const std::filesystem::path& root,const std::string& name,
 const spg_t& pg,uint32_t epoch,uint8_t op,uint64_t id,const hobject_t& begin,const hobject_t& end) {
 if (begin > end) throw std::runtime_error("native range is reversed");
 auto source=ceph::make_message<MOSDBackoff>(pg,epoch,op,id,begin,end);
 emit(root,name,*source);
 auto decoded=ceph::make_message<MOSDBackoff>();
 decoded->set_header(source->get_header());
 ceph::buffer::list payload(source->get_payload());decoded->set_payload(payload);
 decoded->set_data(source->get_data());decoded->decode_payload();
 if(decoded->pgid!=pg||decoded->map_epoch!=epoch||decoded->op!=op||decoded->id!=id||decoded->begin!=begin||decoded->end!=end)
  throw std::runtime_error("native backoff decoder changed identity or bounds");
 // Decoder comparison also checks C++ canonical hobject order independently
 // of Go, including the effective key and bit-reversed object hash.
 std::ofstream out(root/(name+".decoded-ops.json"));
 out << "[{\"code\":" << unsigned(decoded->op) << ",\"id\":" << decoded->id
     << ",\"map_epoch\":" << decoded->map_epoch << ",\"single\":" << (decoded->begin==decoded->end?"true":"false") << "}]\n";
}
} // namespace
int main(int argc,char** argv) {
 try {
  if(argc!=2)throw std::runtime_error("usage: native-backoff-encoder OUTPUT_DIR");
  const std::filesystem::path root(argv[1]);std::filesystem::create_directories(root);
  const spg_t pg(pg_t(0x12,7));
  const hobject_t single(object_t(std::string("bin\0\xff",5)),"route-key",CEPH_NOSNAP,0x11223344,7,"tenant");
  const hobject_t begin(object_t("a"),"k",CEPH_NOSNAP,0x11223344,7,"tenant");
  const hobject_t end(object_t("z"),"route",CEPH_NOSNAP,0x11223344,7,"tenant");
  emit_backoff(root,"backoff-native-event-v1-block-single",pg,11,CEPH_OSD_BACKOFF_OP_BLOCK,17,single,single);
  emit_backoff(root,"backoff-native-event-v1-block-range",pg,11,CEPH_OSD_BACKOFF_OP_BLOCK,std::numeric_limits<uint64_t>::max(),begin,end);
  emit_backoff(root,"backoff-native-event-v1-ack-range",pg,11,CEPH_OSD_BACKOFF_OP_ACK_BLOCK,std::numeric_limits<uint64_t>::max(),begin,end);
  emit_backoff(root,"backoff-native-event-v1-unblock-range",pg,12,CEPH_OSD_BACKOFF_OP_UNBLOCK,std::numeric_limits<uint64_t>::max(),begin,end);
  emit_backoff(root,"backoff-native-event-v1-block-sharded",spg_t(pg_t(2,9),shard_id_t(3)),19,CEPH_OSD_BACKOFF_OP_BLOCK,0,hobject_t(),hobject_t::get_max());
  return 0;
 }catch(const std::exception& error){std::cerr<<error.what()<<"\n";return 1;}
}
