// Offline Tentacle v20.2.4 oracle, 7f793731f1b39eb4f465e960113d2363c311b964.
// Invoke the LGPL-2.1 Ceph library for the MGR command objecter. The
// messenger supplies the source, and MCommand has no client_inc field.
#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "msg/async/frames_v2.h"
#include <filesystem>
#include <fstream>
#include <stdexcept>

namespace {
constexpr uint64_t features = 0x2a0004001080a237ULL;
constexpr uint64_t required = 0x0800000000000000ULL;
constexpr uint64_t gid = 4242;

void require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}
void write(const std::filesystem::path& path, const ceph::buffer::list& value) {
  std::ofstream out(path, std::ios::binary);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  const std::string bytes = value.to_str();
  out.write(bytes.data(), bytes.size());
}
ceph::buffer::list value(const std::string& bytes) {
  ceph::buffer::list result;
  result.append(bytes);
  return result;
}

template<class T>
ceph::ref_t<T> emit(const std::filesystem::path& root, const std::string& name,
                    ceph::ref_t<T> req, entity_name_t source) {
  req->set_seq(1);
  req->set_priority(CEPH_MSG_PRIO_DEFAULT);
  req->encode(features, MSG_CRC_ALL, true);
  const auto& h = req->get_header();
  const auto& footer = req->get_footer();
  ceph_msg_header2 h2{};
  h2.seq = h.seq; h2.tid = h.tid; h2.type = h.type;
  h2.priority = h.priority; h2.version = h.version; h2.data_off = h.data_off;
  h2.ack_seq = 3; h2.flags = footer.flags;
  h2.compat_version = h.compat_version; h2.reserved = h.reserved;
  auto frame = ceph::msgr::v2::MessageFrame::Encode(h2, req->get_payload(), req->get_middle(), req->get_data());
  ceph::buffer::list header;
  header.append(reinterpret_cast<const char*>(&frame.header()), sizeof(frame.header()));
  write(root / (name + ".header.bin"), header);
  write(root / (name + ".front.bin"), req->get_payload());
  write(root / (name + ".middle.bin"), req->get_middle());
  write(root / (name + ".data.bin"), req->get_data());

  auto decoded = ceph::make_message<T>();
  auto decoded_header = h;
  decoded_header.src.type = source.type();
  decoded_header.src.num = source.num();
  decoded->set_header(decoded_header);
  ceph::buffer::list front(req->get_payload()), data(req->get_data());
  decoded->set_payload(front);
  decoded->set_data(data);
  decoded->decode_payload();
  require(decoded->get_source() == source && decoded->get_tid() == req->get_tid(),
          "source or TID mismatch");
  return decoded;
}
}

int main(int argc, char** argv) {
  require(argc == 2, "expected output directory");
  const std::filesystem::path root(argv[1]);
  std::filesystem::create_directories(root);
  using namespace ceph::msgr::v2;
  ceph::crypto::onwire::rxtx_t crypto{};
  ceph::compression::onwire::rxtx_t compression{};
  FrameAssembler assembler(&crypto, true, true, &compression);
  entity_addrvec_t self, peer;
  require(self.parse("[v2:192.0.2.2:0/23]") && peer.parse("[v2:192.0.2.1:6804/0]"), "addresses");
  auto identity = HelloFrame::Encode(CEPH_ENTITY_TYPE_MGR, peer.front()).get_buffer(assembler);
  identity.append(ClientIdentFrame::Encode(self, peer.front(), gid, 11, features,
                  required, 0, 0x1111222233334444ULL).get_buffer(assembler));
  write(root / "ident.bin", identity);

  uuid_d fsid;
  require(fsid.parse("01000000-0000-0000-0000-000000000000"), "fsid");
  for (int tid : {1, 2}) {
    auto req = ceph::make_message<MCommand>(fsid);
    req->set_tid(tid);
    req->cmd = {tid == 1 ? R"({"prefix":"status"})" : R"({"prefix":"query","pgid":"7.a"})"};
    auto input = value(tid == 1 ? "" : "input");
    req->set_data(input);
    auto received = emit<MCommand>(root, "request" + std::to_string(tid), req, entity_name_t::MGR(gid));
    require(received->cmd == req->cmd && received->fsid == fsid &&
            received->get_data().to_str() == req->get_data().to_str(), "command mismatch");
    auto reply = ceph::make_message<MCommandReply>(received.get(), tid == 1 ? 0 : -EACCES);
    reply->rs = tid == 1 ? "" : "denied";
    auto output = value(tid == 1 ? "output" : "");
    reply->set_data(output);
    auto result = emit<MCommandReply>(root, "reply" + std::to_string(tid), reply, entity_name_t::OSD(3));
    require(int(result->r) == (tid == 1 ? 0 : -EACCES) && result->rs == reply->rs &&
            result->get_data().to_str() == reply->get_data().to_str(), "reply mismatch");
  }
}
