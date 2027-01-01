// Offline Messenger v2.1 vectors. Invoke the LGPL Ceph implementation in
// src/msg/async/{crypto_onwire.cc,frames_v2.cc} with synthetic test inputs.
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "msg/async/crypto_onwire.h"
#include "msg/async/frames_v2.h"
#include <filesystem>
#include <fstream>

int main(int argc, char** argv) {
  if (argc != 2 || !std::filesystem::create_directories(argv[1])) return 1;
  CephInitParameters params(CEPH_ENTITY_TYPE_CLIENT);
  auto cct = common_preinit(params, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
  cct->_conf.apply_changes(nullptr);
  common_init_finish(cct);
  AuthConnectionMeta meta;
  meta.con_mode = CEPH_CON_MODE_SECURE;
  for (int i = 0; i < 40; ++i) meta.connection_secret.push_back(char(i));
  using namespace ceph::msgr::v2;
  for (unsigned count : {1u, 3u}) {
    auto crypto = ceph::crypto::onwire::rxtx_t::create_handler_pair(cct, meta, true, true);
    ceph::compression::onwire::rxtx_t compression{};
    FrameAssembler assembler(&crypto, true, true, &compression);
    ceph::buffer::list parts[3];
    const uint16_t align[] = {8, 8, 8};
    for (unsigned i = 0; i < count; ++i)
      parts[i].append(std::string(41 + i, char('a' + i)));
    auto wire = assembler.assemble_frame(Tag::MESSAGE, parts, align, count).to_str();
    std::ofstream out(std::filesystem::path(argv[1]) / std::to_string(count), std::ios::binary);
    out.exceptions(std::ios::failbit | std::ios::badbit);
    out.write(wire.data(), wire.size());
  }
  cct->put();
}
