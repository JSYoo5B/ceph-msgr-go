// Development-only wrapper for the retained Tentacle v20.2.4 vectors
// and the v20.2.6 reference SDK. See native_builder.py for source pins.
// LGPL-2.1 native implementation is invoked, not copied.
//
// Vectors for the MON-role primitives. The wrapper starts the Go oracle
// (TestMonRoleNativeOracle in internal/cephx/mon_role_native_test.go, a
// test binary given as the second argument) on two FIFOs and drives native
// code and the oracle against each other, one request line and one answer
// line at a time. Each recorded step is the request, the oracle's answer
// and what native code did with it:
// - native-peer-authorizer-<key>-<mode>: a MON-peer authorizer built as
//   Monitor::get_authorizer builds it (all-ones secret ID, mon. secret),
//   verified by the Go MON-peer verifier; the native client adds the Go
//   challenge and verifies the Go reply and connection secret.
// - go-peer-authorizer-<key>-<mode> and go-mgr-authorizer-<key>: the Go
//   MON-peer and MON-to-MGR authorizers verified by native
//   cephx_verify_authorizer (mon. secret through the all-ones ID, and the
//   rotating MGR secret 9); Go's connection secret must equal native's.
// - auth-mode-mon-<key>: a native CephxClientHandler (mgr.x) against the Go
//   AUTH_MODE_MON server: a new global ID, a reclaim with the old ticket,
//   service tickets (PRINCIPAL_SESSION_KEY) and the rotating MGR secrets.
// - refusals: inputs native code refuses (cephx_verify_authorizer, the
//   service consumer caps decoder on v20.2.4, or CephxServiceHandler)
//   and the Go answer to the same input.
// - frames: CRC-mode msgr2.1 lossless-session frames assembled natively.
// All keys are synthetic constants shared with the oracle; none belongs to
// a cluster.
#include "native_bytes.h"
#include "auth/Auth.h"
#include "auth/Crypto.h"
#include "auth/KeyRing.h"
#include "auth/RotatingKeyRing.h"
#include "auth/cephx/CephxClientHandler.h"
#include "auth/cephx/CephxKeyServer.h"
#include "auth/cephx/CephxProtocol.h"
#include "auth/cephx/CephxServiceHandler.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "msg/async/compression_onwire.h"
#include "msg/async/crypto_onwire.h"
#include "msg/async/frames_v2.h"
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <sstream>
#include <stdexcept>
#include <string>
#include <tuple>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {
CephContext* context = nullptr;
using namespace ceph::msgr::v2;
using ceph::decode;
using ceph::encode;

void require(bool condition, const std::string& reason) {
  if (!condition) throw std::runtime_error(reason);
}
std::string hex(const std::string& input) {
  return input.empty() ? "-" : native_vector::hex(input);
}
std::string unhex(const std::string& input) {
  if (input == "-") return "";
  require(input.size() % 2 == 0, "odd hex");
  std::string out;
  for (size_t i = 0; i < input.size(); i += 2) out += char(std::stoi(input.substr(i, 2), nullptr, 16));
  return out;
}
ceph::buffer::list bl_of(const std::string& s) {
  ceph::buffer::list bl;
  bl.append(s);
  return bl;
}
std::vector<std::string> fields(const std::string& line) {
  std::istringstream in(line);
  std::vector<std::string> out;
  for (std::string f; in >> f;) out.push_back(f);
  return out;
}
CryptoKey key(int type, unsigned char fill, utime_t created = {}) {
  std::string secret(type == CEPH_CRYPTO_AES256KRB5 ? 32 : 16, char(fill));
  ceph::buffer::ptr p(secret.data(), secret.size());
  return CryptoKey(type, created, p);
}
// same compares type and secret: a CryptoKey encodes u16 type, utime_t
// created (8 bytes), then the length-prefixed secret.
bool same(const CryptoKey& a, const CryptoKey& b) {
  ceph::buffer::list x, y;
  a.encode(x);
  b.encode(y);
  const std::string s = x.to_str(), t = y.to_str();
  return s.size() > 10 && t.size() > 10 && s.substr(0, 2) == t.substr(0, 2) && s.substr(10) == t.substr(10);
}
EntityName entity(uint32_t type, const std::string& id) {
  EntityName name;
  name.set(type, id);
  return name;
}

// The constants of internal/cephx/mon_role_native_test.go.
constexpr unsigned char mon_secret_fill = 0x41, mgr_secret_fill = 0x51, daemon_fill = 0x66;
constexpr uint64_t mgr_secret_id = 9;

// Keys is a KeyStore with named secrets and service secrets.
struct Keys : public KeyStore {
  std::map<std::string, CryptoKey> named;
  std::map<std::pair<uint32_t, uint64_t>, CryptoKey> services;
  bool get_secret(const EntityName& name, CryptoKey& out) const override {
    auto it = named.find(name.to_str());
    if (it == named.end()) return false;
    out = it->second;
    return true;
  }
  bool get_service_secret(uint32_t service, uint64_t id, CryptoKey& out) const override {
    auto it = services.find({service, id});
    if (it == services.end()) return false;
    out = it->second;
    return true;
  }
};

// AllCiphers is a native KeyServer that admits aes as well as aes256k.
struct AllCiphers : public KeyServer {
  AllCiphers(CephContext* cct, KeyRing* extra) : KeyServer(cct, extra) {}
  bool is_cipher_allowed(int cipher) const override {
    return cipher == CEPH_CRYPTO_AES || cipher == CEPH_CRYPTO_AES256KRB5;
  }
};

EntityAuth entity_auth(const CryptoKey& k, const std::map<std::string, std::string>& caps) {
  EntityAuth a;
  a.key = k;
  for (const auto& [service, text] : caps) encode(text, a.caps[service]);
  return a;
}

// Oracle is the Go test binary answering on two FIFOs.
class Oracle {
  pid_t pid = -1;
  FILE* in = nullptr;
  FILE* out = nullptr;

 public:
  Oracle(const std::string& binary, const std::filesystem::path& dir) {
    const auto request = dir / "oracle-in", answer = dir / "oracle-out";
    require(mkfifo(request.c_str(), 0600) == 0 && mkfifo(answer.c_str(), 0600) == 0, "mkfifo");
    pid = fork();
    require(pid >= 0, "fork");
    if (pid == 0) {
      setenv("CEPH_MSGR_MON_ROLE_ORACLE_IN", request.c_str(), 1);
      setenv("CEPH_MSGR_MON_ROLE_ORACLE_OUT", answer.c_str(), 1);
      execl(binary.c_str(), binary.c_str(), "-test.run", "^TestMonRoleNativeOracle$", "-test.count", "1",
            static_cast<char*>(nullptr));
      _exit(127);
    }
    in = fopen(request.c_str(), "w");
    out = fopen(answer.c_str(), "r");
    require(in && out, "oracle FIFOs");
  }
  std::string ask(const std::string& line) {
    require(fputs((line + "\n").c_str(), in) >= 0 && fflush(in) == 0, "oracle write");
    std::string answer;
    for (int c; (c = fgetc(out)) != EOF && c != '\n';) answer += char(c);
    require(!answer.empty(), "oracle ended");
    return answer;
  }
  int finish() {
    fclose(in);
    std::string rest;
    for (int c; (c = fgetc(out)) != EOF;) rest += char(c);
    fclose(out);
    int status = 0;
    require(waitpid(pid, &status, 0) == pid, "oracle reap");
    return WIFEXITED(status) ? WEXITSTATUS(status) : 128;
  }
};

struct Step {
  std::string request, answer, native;
};
using Steps = std::vector<Step>;

std::string json(const std::string& s) {
  for (char c : s) require(c >= 0x20 && c != '"' && c != '\\', "unescaped JSON text");
  return "\"" + s + "\"";
}
std::string json_steps(const std::map<std::string, Steps>& set) {
  std::string out = "{";
  for (const auto& [name, steps] : set) {
    out += (out.size() > 1 ? "," : "") + json(name) + ":[";
    for (size_t i = 0; i < steps.size(); i++) {
      out += (i ? "," : "") + std::string("{\"request\":") + json(steps[i].request) +
             ",\"answer\":" + json(steps[i].answer) + ",\"native\":" + json(steps[i].native) + "}";
    }
    out += "]";
  }
  return out + "}";
}

// Run records one step: the oracle answer must start with "ok" unless a
// refusal is expected.
struct Run {
  Oracle& oracle;
  Steps steps;
  std::vector<std::string> ask(const std::string& request, bool refusal = false) {
    std::string answer = oracle.ask(request);
    steps.push_back({request, answer, "none"});
    auto f = fields(answer);
    require(refusal || (!f.empty() && f[0] == "ok"), "oracle refused " + request.substr(0, 40) + ": " + answer);
    return f;
  }
  void native(const std::string& verdict) { steps.back().native = verdict; }
};

// mon_authorizer builds the MON-peer authorizer as Monitor::get_authorizer
// does: a mon. ticket with global ID 0 for service, sealed with secret
// under the all-ones secret ID, through a native KeyServer.
std::unique_ptr<CephXAuthorizer> mon_authorizer(int type, uint32_t service, const CryptoKey& secret) {
  KeyRing ring;
  AllCiphers ks(context, &ring);
  ks.add_auth(entity(CEPH_ENTITY_TYPE_MON, ""), entity_auth(key(type, mon_secret_fill), {{"mon", "allow *"}}));
  CephXServiceTicketInfo auth_ticket_info;
  auth_ticket_info.ticket.name = entity(CEPH_ENTITY_TYPE_MON, "");
  auth_ticket_info.ticket.global_id = 0;
  CephXSessionAuthInfo info;
  require(ks.build_session_auth_info(service, auth_ticket_info.ticket, secret, (uint64_t)-1, secret.get_type(), info) == 0,
          "native session auth info");
  CephXTicketBlob blob;
  require(cephx_build_service_ticket_blob(context, info, blob), "native ticket blob");
  CephXTicketHandler handler(context, service);
  handler.ticket = blob;
  handler.session_key = info.session_key;
  handler.have_key_flag = true;
  std::unique_ptr<CephXAuthorizer> a(handler.build_authorizer(0));
  require(a != nullptr, "native authorizer");
  return a;
}

struct Verified {
  bool accepted;
  bool challenged;
  std::string reply, secret;
  CephXServiceTicketInfo info;
};
Verified native_verify(const KeyStore& keys, const std::string& payload, size_t secret_length,
                       std::unique_ptr<AuthAuthorizerChallenge>* challenge) {
  Verified v;
  ceph::buffer::list in = bl_of(payload), reply;
  auto p = in.cbegin();
  v.accepted = cephx_verify_authorizer(context, keys, p, secret_length, v.info, challenge, &v.secret, &reply);
  v.challenged = challenge && *challenge;
  v.reply = reply.to_str();
  return v;
}

void native_peer_authorizer(Oracle& oracle, std::map<std::string, Steps>& out, const std::string& kind, int type,
                            bool secure) {
  const std::string name = "native-peer-authorizer-" + kind + (secure ? "-secure" : "-crc");
  Run run{oracle};
  auto authorizer = mon_authorizer(type, CEPH_ENTITY_TYPE_MON, key(type, mon_secret_fill));
  auto f = run.ask("peer_verify " + name + " " + kind + (secure ? " 1 " : " 0 ") + hex(authorizer->bl.to_str()));
  require(f.size() == 3 && f[1] == "0", name + ": Go did not challenge");
  require(authorizer->add_challenge(context, bl_of(unhex(f[2]))), name + ": native add_challenge");
  run.native("challenge opened");
  f = run.ask("verify_more " + hex(authorizer->bl.to_str()));
  require(f.size() == 8 && f[1] == "1" && f[3] == "mon." && f[4] == "0", name + ": Go verdict");
  ceph::buffer::list reply = bl_of(unhex(f[2]));
  auto r = reply.cbegin();
  std::string secret;
  require(authorizer->verify_reply(r, &secret), name + ": native verify_reply");
  require(hex(secret) == f[7] && secret.size() == (secure ? 64u : 0u), name + ": connection secret");
  run.native("reply verified");
  out[name] = run.steps;
}

void go_authorizer(Oracle& oracle, std::map<std::string, Steps>& out, const std::string& name, const std::string& build,
                   const Keys& keys, bool secure) {
  Run run{oracle};
  const size_t length = secure ? 64 : 0;
#ifdef MSGR_RETAINED_TENTACLE
  auto f = run.ask(build);
#else
  auto f = run.ask(build + " explicit_caps");
#endif
  std::unique_ptr<AuthAuthorizerChallenge> challenge;
  Verified v = native_verify(keys, unhex(f[1]), length, &challenge);
  require(!v.accepted && v.challenged, name + ": native did not challenge");
  run.native("challenged");
  f = run.ask("more " + hex(v.reply));
  v = native_verify(keys, unhex(f[1]), length, &challenge);
  require(v.accepted && v.info.ticket.name.to_str() == "mon." && v.info.ticket.global_id == 0 &&
              v.secret.size() == length, name + ": native refused the response");
#ifdef MSGR_RETAINED_TENTACLE
  require(v.info.ticket.caps.allow_all, name + ": native caps differ");
  run.native("accepted mon. global ID 0 allow_all");
#else
  require(!v.info.ticket.caps.allow_all, name + ": expected explicit caps");
  auto caps = v.info.ticket.caps.caps.cbegin();
  std::string text;
  ceph::decode(text, caps);
  require(text == "allow *" && caps.end(), name + ": native caps differ");
  run.native("accepted mon. global ID 0 with explicit caps");
#endif
  f = run.ask(std::string("finish ") + (secure ? "1 " : "0 ") + hex(v.reply));
  require(f.size() == 2 && f[1] == hex(v.secret), name + ": connection secret differs");
  run.native("secret matches");
  out[name] = run.steps;
}

std::string initial(const EntityName& name, uint64_t global_id) {
  ceph::buffer::list bl;
  __u8 mode = AUTH_MODE_MON;
  encode(mode, bl);
  encode(name, bl);
  encode(global_id, bl);
  return bl.to_str();
}

void auth_mode_mon(Oracle& oracle, std::map<std::string, Steps>& out, const std::string& kind, int type) {
  const std::string name = "auth-mode-mon-" + kind;
  const EntityName mgr = entity(CEPH_ENTITY_TYPE_MGR, "x");
  require(context->_conf->name == mgr, "wrapper context is not mgr.x");
  KeyRing ring;
  ring.add(mgr, key(type, daemon_fill));
  RotatingKeyRing rotating(context, CEPH_ENTITY_TYPE_MGR, &ring);
  CephxClientHandler client(context, &rotating);
  client.init(mgr);
  client.set_want_keys(CEPH_ENTITY_TYPE_MON);
  Run run{oracle};
  for (const auto& [label, global_id] : std::vector<std::pair<std::string, uint64_t>>{{"new", 0}, {"reclaim", 4101}}) {
    client.reset();
    run.ask("mon_server " + name + "-" + label + " " + kind + " 1");
    auto f = run.ask("mon_verify " + hex(initial(mgr, global_id)));
    require(f.size() == 3 && f[1] == "0", name + ": Go did not challenge");
    ceph::buffer::list challenge = bl_of(unhex(f[2]));
    auto c = challenge.cbegin();
    require(client.handle_response(0, c, nullptr, nullptr) == -EAGAIN, name + ": native refused the challenge");
    run.native("server challenge accepted");
    client.prepare_build_request();
    ceph::buffer::list request;
    require(client.build_request(request) == 0, name + ": native request");
    f = run.ask("mon_verify " + hex(request.to_str()));
    const std::string status = global_id ? "reclaim_ok" : "new_ok";
    require(f.size() == 7 && f[1] == "1" && f[3] == "mgr.x" && f[4] == "4101" && f[5] == status,
            name + ": Go verdict " + label);
    ceph::buffer::list reply = bl_of(unhex(f[2]));
    auto r = reply.cbegin();
    CryptoKey session;
    std::string secret;
    require(client.handle_response(0, r, &session, &secret) == 0, name + ": native refused the session key " + label);
    require(hex(secret) == f[6] && secret.size() == 64, name + ": connection secret " + label);
    client.set_global_id(4101);
    run.native(label + " session key opened, connection secret matches");
  }
  client.set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD | CEPH_ENTITY_TYPE_MGR);
  require(client.need_tickets(), name + ": no service tickets needed");
  client.prepare_build_request();
  ceph::buffer::list request;
  require(client.build_request(request) == 0, name + ": native principal request");
  auto f = run.ask("mon_handle " + hex(request.to_str()));
  require(f.size() == 3 && f[1] == "0", name + ": Go principal status");
  ceph::buffer::list reply = bl_of(unhex(f[2]));
  auto r = reply.cbegin();
  require(client.handle_response(0, r, nullptr, nullptr) == 0 && !client.need_tickets(), name + ": native tickets");
  for (uint32_t service : {CEPH_ENTITY_TYPE_MON, CEPH_ENTITY_TYPE_OSD, CEPH_ENTITY_TYPE_MGR}) {
    std::unique_ptr<AuthAuthorizer> a(client.build_authorizer(service));
    require(a != nullptr, name + ": no ticket for a service");
  }
  run.native("service tickets opened for mon, osd and mgr");
  ceph::buffer::list rotating_request;
  require(client.build_rotating_request(rotating_request), name + ": native rotating request");
  f = run.ask("mon_handle " + hex(rotating_request.to_str()));
  require(f.size() == 3 && f[1] == "0", name + ": Go rotating status");
  reply = bl_of(unhex(f[2]));
  r = reply.cbegin();
  require(client.handle_response(0, r, nullptr, nullptr) == 0, name + ": native rotating");
  for (uint64_t id = 4; id <= 6; id++) {
    CryptoKey got;
    require(rotating.get_service_secret(CEPH_ENTITY_TYPE_MGR, id, got) && same(got, key(type, 0x70 + id)),
            name + ": rotating secret differs");
  }
  run.native("rotating opened");
  out[name] = run.steps;
}

void refusals(Oracle& oracle, std::map<std::string, Steps>& out) {
  const int type = CEPH_CRYPTO_AES256KRB5;
  Keys keys;
  keys.named["mon."] = key(type, mon_secret_fill);
  keys.named["osd.0"] = key(type, 0x68);
  keys.services[{CEPH_ENTITY_TYPE_OSD, 4}] = key(type, 0x64);
  keys.services[{CEPH_ENTITY_TYPE_MGR, 5}] = key(type, 0x65);
  auto authorizer_refusal = [&](const std::string& name, const std::string& request, const std::string& payload) {
    std::unique_ptr<AuthAuthorizerChallenge> challenge;
    Verified v = native_verify(keys, payload, 64, &challenge);
    require(!v.accepted && !v.challenged, name + ": native admitted the input");
    Run run{oracle};
    run.ask(request + " " + hex(payload), true);
    run.native("refused by cephx_verify_authorizer");
    out[name] = run.steps;
  };
  for (const auto& [kind, t] : std::vector<std::pair<std::string, int>>{{"aes256k", CEPH_CRYPTO_AES256KRB5}, {"aes", CEPH_CRYPTO_AES}}) {
    Keys k;
    k.named["mon."] = key(t, mon_secret_fill);
    auto wrong = mon_authorizer(t, CEPH_ENTITY_TYPE_MON, key(t, mon_secret_fill + 1));
    const std::string name = "wrong-mon-key-" + kind;
    std::unique_ptr<AuthAuthorizerChallenge> challenge;
    Verified v = native_verify(k, wrong->bl.to_str(), 64, &challenge);
    require(!v.accepted && !v.challenged, name + ": native admitted the input");
    Run run{oracle};
    run.ask("peer_verify " + name + " " + kind + " 1 " + hex(wrong->bl.to_str()), true);
    run.native("refused by cephx_verify_authorizer");
    out[name] = run.steps;
  }
  // The all-ones ID for the OSD service: native looks up the secret of
  // the bare service name osd., which an OSD keyring does not hold.
  authorizer_refusal("all-ones-osd-aes256k", "svc_verify all-ones-osd osd aes256k 1",
                     mon_authorizer(type, CEPH_ENTITY_TYPE_OSD, key(type, 0x64))->bl.to_str());
  // A truncated MON-peer authorizer.
  {
    std::string good = mon_authorizer(type, CEPH_ENTITY_TYPE_MON, key(type, mon_secret_fill))->bl.to_str();
    authorizer_refusal("truncated-authorizer", "peer_verify truncated aes256k 1", good.substr(0, good.size() / 2));
  }
  // Caps that are not one encoded string, in a client.admin ticket for
  // the MGR service. In v20.2.4 the verifier completes the handshake
  // before DaemonServer::ms_handle_fast_authentication decodes the caps.
  // In v20.2.6 cephx_verify_authorizer refuses the first request.
  {
    const std::string name = "caps-encoding-aes256k";
    CephXServiceTicketInfo info;
    info.ticket.name = entity(CEPH_ENTITY_TYPE_CLIENT, "admin");
    info.ticket.global_id = 4101;
    info.ticket.created = utime_t(1767225600, 0);
    info.ticket.expires = utime_t(1767229200, 0);
    info.ticket.caps.allow_all = false;
    info.ticket.caps.caps.append(std::string("\x05\x00\x00\x00" "a", 5));
#ifdef MSGR_RETAINED_TENTACLE
    info.session_key = key(type, 0x53);
#else
    info.session_key = key(type, 0x53, info.ticket.created);
#endif
    std::string error;
    CephXTicketHandler handler(context, CEPH_ENTITY_TYPE_MGR);
    encode_encrypt_enc_bl(context, info, keys.services[{CEPH_ENTITY_TYPE_MGR, 5}], CEPHX_KEY_USAGE_TICKET_INFO,
                          handler.ticket.blob, error);
    require(error.empty(), name + ": seal");
    handler.ticket.secret_id = 5;
    handler.session_key = info.session_key;
    handler.have_key_flag = true;
    std::unique_ptr<CephXAuthorizer> a(handler.build_authorizer(4101));
    const std::string first = a->bl.to_str();
    std::unique_ptr<AuthAuthorizerChallenge> challenge;
    Verified v = native_verify(keys, first, 64, &challenge);
#ifdef MSGR_RETAINED_TENTACLE
    require(!v.accepted && v.challenged, name + ": native did not challenge");
    require(a->add_challenge(context, bl_of(v.reply)), name + ": add_challenge");
    v = native_verify(keys, a->bl.to_str(), 64, &challenge);
    require(v.accepted, name + ": native verifier refused");
    bool decoded = true;
    try {
      std::string text;
      auto p = v.info.ticket.caps.caps.cbegin();
      decode(text, p);
    } catch (const ceph::buffer::error&) {
      decoded = false;
    }
    require(!decoded, name + ": native decoded the caps");
    const char* verdict = "refused by the native caps decode after cephx_verify_authorizer";
#else
    require(!v.accepted && !v.challenged, name + ": expected verifier refusal");
    const char* verdict = "refused by cephx_verify_authorizer";
#endif
    Run run{oracle};
    run.ask("svc_verify caps-encoding mgr aes256k 1 " + hex(first), true);
    run.native(verdict);
    out[name] = run.steps;
  }
  // AUTH_MODE_MON refusals against native CephxServiceHandler.
  KeyRing ring;
  AllCiphers ks(context, &ring);
  ks.add_auth(entity(CEPH_ENTITY_TYPE_MGR, "x"), entity_auth(key(type, daemon_fill), {{"mon", "allow profile mgr"}}));
  auto authenticate = [&](const CryptoKey& secret, uint64_t server_challenge) {
    ceph::buffer::list bl;
    CephXRequestHeader header;
    header.request_type = CEPHX_GET_AUTH_SESSION_KEY;
    encode(header, bl);
    CephXAuthenticate req;
    req.client_challenge = 0x0102030405060708ull;
    std::string error;
    CryptoKey k = secret;
    cephx_calc_client_server_challenge(context, k, server_challenge, req.client_challenge, &req.key, error);
    require(error.empty(), "native proof");
    req.other_keys = CEPH_ENTITY_TYPE_AUTH | CEPH_ENTITY_TYPE_MON;
    req.old_ticket_may_be_omitted = false;
    encode(req, bl);
    return bl.to_str();
  };
  auto challenge_of = [](const std::string& bytes) {
    ceph::buffer::list bl = bl_of(bytes);
    auto p = bl.cbegin();
    CephXServerChallenge ch;
    decode(ch, p);
    return ch.server_challenge;
  };
  for (const auto& [name, who, truncate] : std::vector<std::tuple<std::string, EntityName, bool>>{
           {"unknown-entity-aes256k", entity(CEPH_ENTITY_TYPE_CLIENT, "nobody"), false},
           {"truncated-request", entity(CEPH_ENTITY_TYPE_MGR, "x"), true}}) {
    const CryptoKey secret = key(type, truncate ? daemon_fill : 0x67);
    CephxServiceHandler service(context, &ks);
    ceph::buffer::list start;
    AuthCapsInfo caps;
    require(service.start_session(who, 4102, true, &start, &caps) == 0, name + ": native start_session");
    std::string native_request = authenticate(secret, challenge_of(start.to_str()));
    if (truncate) native_request.resize(2 + 5);
    ceph::buffer::list in = bl_of(native_request), result;
    auto p = in.cbegin();
    CryptoKey session;
    std::string connection_secret;
    int code = service.handle_request(p, 64, &result, &caps, &session, &connection_secret);
    require(code < 0, name + ": native admitted the request");
    Run run{oracle};
    run.ask("mon_server " + name + " aes256k 1");
    auto f = run.ask("mon_verify " + hex(initial(who, 0)));
    require(f.size() == 3 && f[1] == "0", name + ": Go did not challenge");
    run.native("challenge issued by native start_session too");
    std::string go_request = authenticate(secret, challenge_of(unhex(f[2])));
    if (truncate) go_request.resize(2 + 5);
    run.ask("mon_verify " + hex(go_request), true);
    run.native("refused " + std::to_string(code));
    out[name] = run.steps;
  }
}

std::string frames() {
  ceph::crypto::onwire::rxtx_t crypto{};
  ceph::compression::onwire::rxtx_t compression{};
  FrameAssembler assembler(&crypto, true, true, &compression);
  entity_addrvec_t self, peer;
  require(self.parse("[v2:192.0.2.1:3300/0]") && peer.parse("[v2:192.0.2.9:3300/0]"), "addresses");
  const uint64_t supported = 0x3f01cfbffffdffffull, required = 0x0401020002040000ull;
  const uint64_t client_cookie = 0x1111222233334444ull, server_cookie = 0x5555666677778888ull;
  std::string out;
  auto add = [&out](const std::string& name, ceph::buffer::list bl) {
    out += (out.empty() ? "" : ",") + json(name) + ":" + json(hex(bl.to_str()));
  };
  add("client_ident", ClientIdentFrame::Encode(self, peer.front(), 7, 11, supported, required, 0, client_cookie)
                          .get_buffer(assembler));
  add("server_ident", ServerIdentFrame::Encode(self, 7, 13, supported, required, 0, server_cookie).get_buffer(assembler));
  add("reconnect", ReconnectFrame::Encode(self, client_cookie, server_cookie, 12, 3, 41).get_buffer(assembler));
  add("reconnect_ok", ReconnectOkFrame::Encode(41).get_buffer(assembler));
  add("retry", RetryFrame::Encode(4).get_buffer(assembler));
  add("retry_global", RetryGlobalFrame::Encode(17).get_buffer(assembler));
  add("wait", WaitFrame::Encode().get_buffer(assembler));
  add("reset_full", ResetFrame::Encode(true).get_buffer(assembler));
  add("reset_partial", ResetFrame::Encode(false).get_buffer(assembler));
  return "{" + out + "}";
}
}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 3) throw std::runtime_error("usage: mon_role_native_encoder OUTPUT_DIR ORACLE_TEST_BINARY");
    const std::filesystem::path root(argv[1]);
    require(std::filesystem::create_directories(root), "use a fresh output directory");
    CephInitParameters parameters(CEPH_ENTITY_TYPE_MGR);
    parameters.name.set(CEPH_ENTITY_TYPE_MGR, "x");
    context = common_preinit(parameters, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
    context->_conf.apply_changes(nullptr);
    common_init_finish(context);
    Oracle oracle(argv[2], root);
    std::map<std::string, Steps> exchanges, refused;
    for (const auto& [kind, type] : std::vector<std::pair<std::string, int>>{{"aes256k", CEPH_CRYPTO_AES256KRB5}, {"aes", CEPH_CRYPTO_AES}}) {
      for (bool secure : {true, false}) {
        native_peer_authorizer(oracle, exchanges, kind, type, secure);
        Keys mon;
        mon.named["mon."] = key(type, mon_secret_fill);
        const std::string name = "go-peer-authorizer-" + kind + (secure ? "-secure" : "-crc");
        go_authorizer(oracle, exchanges, name, "peer_build " + name + " " + kind, mon, secure);
      }
      Keys mgr;
      mgr.services[{CEPH_ENTITY_TYPE_MGR, mgr_secret_id}] = key(type, mgr_secret_fill);
      const std::string name = "go-mgr-authorizer-" + kind;
      go_authorizer(oracle, exchanges, name, "mgr_build " + name + " " + kind, mgr, true);
      auth_mode_mon(oracle, exchanges, kind, type);
    }
    refusals(oracle, refused);
    require(oracle.finish() == 0, "oracle exit status");
    std::filesystem::remove(root / "oracle-in");
    std::filesystem::remove(root / "oracle-out");
    std::ofstream file(root / "mon-role.json", std::ios::binary);
    file.exceptions(std::ios::failbit | std::ios::badbit);
    file << "{\"exchanges\":" << json_steps(exchanges) << ",\"refusals\":" << json_steps(refused)
         << ",\"frames\":" << frames() << "}\n";
    std::cout << "MON-role vectors verified\n";
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
