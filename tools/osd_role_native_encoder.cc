// Development-only wrapper around unchanged Ceph Tentacle v20.2.6 headers
// and ceph-common, commit 93037348b1a1afd7601232d52dd4748e7f9c75f5.
// LGPL-2.1 native implementation is invoked, not copied. No Go wire bytes
// are inputs. Every message vector is produced by a fresh native message
// through the canonical Message::encode and decoded again by a different
// fresh native object whose fields are checked before the vector is written.
//
// Vectors for the OSD role's MON and heartbeat sessions (internal/osdrole
// part 1):
// - OSD to MON, encoded with the Go OSD-role MON session mask: MOSDBoot,
//   MOSDAlive, MOSDFailure (failed and alive), MOSDMarkMeDown (with ack, and
//   down and dead), MOSDMarkMeDead, MOSDFull, MOSDBeacon, MOSDPGTemp,
//   MOSDPGCreated, MOSDPGReadyToMerge, MMonGetPurgedSnaps and an
//   MMonSubscribe for osdmap, osd_pg_creates and mgrmap.
// - MON or MGR to OSD: MMonGetPurgedSnapsReply, MOSDPGCreate2, MOSDScrub2,
//   MOSDForceRecovery in its head form and in the 1/1 form written to a
//   session without SERVER_MIMIC (which the Go role refuses).
// - MOSDPing: PING padded to the stock osd_heartbeat_min_size with delta_ub,
//   PING without padding or delta_ub, PING_REPLY with delta_ub and padding,
//   YOU_DIED with negative mono stamps, and fronts the native decoder
//   refuses: a truncated ping and one whose padding runs past the front.
// - For an aes256k and an aes OSD service secret: a CephXServiceTicketInfo
//   for osd.3 sealed natively, a native CephXTicketHandler authorizer for
//   service OSD as MonClient::build_authorizer builds it, the challenge the
//   native cephx_verify_authorizer issues, the native client's response and
//   the native final reply in secure and CRC mode; native verifier results
//   for an authorizer naming service MGR, an unknown secret ID, a ticket
//   sealed with another rotating secret, an expired ticket, empty caps and
//   a caps bufferlist that is not one encoded string.
// All keys are synthetic constants; none belongs to a cluster.
#include "native_features.h"
#include "auth/Auth.h"
#include "auth/Crypto.h"
#include "auth/cephx/CephxProtocol.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "messages/MMonGetPurgedSnaps.h"
#include "messages/MMonGetPurgedSnapsReply.h"
#include "messages/MMonSubscribe.h"
#include "messages/MOSDAlive.h"
#include "messages/MOSDBeacon.h"
#include "messages/MOSDBoot.h"
#include "messages/MOSDFailure.h"
#include "messages/MOSDForceRecovery.h"
#include "messages/MOSDFull.h"
#include "messages/MOSDMarkMeDead.h"
#include "messages/MOSDMarkMeDown.h"
#include "messages/MOSDPGCreate2.h"
#include "messages/MOSDPGCreated.h"
#include "messages/MOSDPGReadyToMerge.h"
#include "messages/MOSDPGTemp.h"
#include "messages/MOSDPing.h"
#include "messages/MOSDScrub2.h"
#include "msg/async/frames_v2.h"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <chrono>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <vector>

namespace {
CephContext* context = nullptr;
const char* fsid_text = "00112233-4455-6677-8899-aabbccddeeff";
// Go session.OSDMonFeatures: the OSD-role MON session mask.
const uint64_t mon_features = native_policy::OSDMonFeatures;
const uint64_t all_features = CEPH_FEATURES_ALL;

void require(bool condition, const char* reason) {
  if (!condition) throw std::runtime_error(reason);
}
std::string hex(const std::string& input) {
  const char* digits = "0123456789abcdef";
  std::string out;
  for (unsigned char b : input) { out += digits[b >> 4]; out += digits[b & 15]; }
  return out;
}
void write(const std::filesystem::path& path, const std::string& value) {
  std::ofstream out(path, std::ios::binary);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out.write(value.data(), value.size());
}
uuid_d fsid() {
  uuid_d u;
  require(u.parse(fsid_text), "fsid parse");
  return u;
}
entity_addrvec_t addrs(int port) {
  entity_addrvec_t v;
  entity_addr_t a2, a1;
  require(a2.parse(("v2:192.0.2.40:" + std::to_string(port) + "/1234").c_str()), "v2 address parse");
  require(a1.parse(("v1:192.0.2.40:" + std::to_string(port + 1) + "/1234").c_str()), "v1 address parse");
  v.v.push_back(a2);
  v.v.push_back(a1);
  return v;
}

std::string emit(const std::filesystem::path& root, const std::string& name, Message* message,
                 uint64_t features, unsigned type, unsigned version, unsigned compat) {
  require(message->empty_payload(), "producer must start with an empty payload");
  message->set_seq(1);
  message->set_tid(0);
  message->set_priority(CEPH_MSG_PRIO_DEFAULT);
  message->encode(features, MSG_CRC_ALL, true);
  const auto& h = message->get_header();
  const auto& footer = message->get_footer();
  require(h.type == type && h.version == version && h.compat_version == compat && h.middle_len == 0 &&
          h.data_len == 0, "native envelope differs");
  ceph_msg_header2 h2{};
  h2.seq = h.seq; h2.tid = h.tid; h2.type = h.type;
  h2.priority = h.priority; h2.version = h.version; h2.data_off = h.data_off;
  h2.ack_seq = 3; h2.flags = footer.flags;
  h2.compat_version = h.compat_version; h2.reserved = h.reserved;
  auto frame = ceph::msgr::v2::MessageFrame::Encode(
      h2, message->get_payload(), message->get_middle(), message->get_data());
  write(root / (name + ".header.bin"),
        std::string(reinterpret_cast<const char*>(&frame.header()), sizeof(frame.header())));
  write(root / (name + ".front.bin"), message->get_payload().to_str());
  std::cout << name << " type=" << type << " v=" << version << " compat=" << compat
            << " front=" << uint32_t(h.front_len) << "\n";
  return message->get_payload().to_str();
}

template<class T>
boost::intrusive_ptr<T> redecode(const Message& source, const std::string& front) {
  auto decoded = ceph::make_message<T>();
  decoded->set_header(source.get_header());
  ceph::buffer::list copy;
  copy.append(front);
  decoded->set_payload(copy);
  decoded->decode_payload();
  return decoded;
}

template<class T>
void refused(const std::filesystem::path& root, const std::string& name, const Message& source, const std::string& front) {
  bool threw = false;
  try {
    redecode<T>(source, front);
  } catch (const ceph::buffer::error&) {
    threw = true;
  }
  require(threw, "native decoder accepted a malformed front");
  write(root / (name + ".front.bin"), front);
  write(root / (name + ".refused"), "");
  std::cout << name << " refused natively\n";
}

pg_t pg(uint64_t pool, uint32_t seed) { return pg_t(seed, pool); }

void mon_messages(const std::filesystem::path& root) {
  using ceph::encode;
  const uuid_d f = fsid();
  {
    OSDSuperblock sb;
    sb.cluster_fsid = f;
    require(sb.osd_fsid.parse("8899aabb-ccdd-eeff-0011-223344556677"), "osd fsid parse");
    sb.whoami = 7;
    sb.current_epoch = 41;
    sb.weight = 0.5;
    auto m = ceph::make_message<MOSDBoot>(sb, 42, 40, addrs(6810), addrs(6820), addrs(6830), all_features);
    m->metadata = {{"arch", "x86_64"}, {"ceph_release", "tentacle"}, {"hostname", "go-osd"}};
    auto front = emit(root, "boot", m.get(), mon_features, MSG_OSD_BOOT, 7, 7);
    auto d = redecode<MOSDBoot>(*m, front);
    require(d->version == 42 && d->sb.whoami == 7 && d->sb.cluster_fsid == f && d->boot_epoch == 40 &&
            d->hb_back_addrs == addrs(6810) && d->hb_front_addrs == addrs(6820) && d->cluster_addrs == addrs(6830) &&
            d->metadata.size() == 3 && d->osd_features == all_features, "boot redecode");
    ceph::buffer::list sbl;
    encode(sb, sbl);
    write(root / "boot.superblock.bin", sbl.to_str());
  }
  {
    auto m = ceph::make_message<MOSDAlive>(42, 43);
    auto front = emit(root, "alive", m.get(), mon_features, MSG_OSD_ALIVE, 1, 1);
    auto d = redecode<MOSDAlive>(*m, front);
    require(d->version == 42 && d->want == 43, "alive redecode");
  }
  for (const auto& [name, flags] : std::vector<std::pair<std::string, uint8_t>>{
           {"failure", MOSDFailure::FLAG_FAILED}, {"failure-alive", MOSDFailure::FLAG_ALIVE}}) {
    auto m = ceph::make_message<MOSDFailure>(f, 5, addrs(6840), 25, 44, flags);
    auto front = emit(root, name, m.get(), mon_features, MSG_OSD_FAILURE, 4, 4);
    auto d = redecode<MOSDFailure>(*m, front);
    require(d->version == 44 && d->target_osd == 5 && d->target_addrs == addrs(6840) && d->epoch == 44 &&
            d->flags == flags && d->failed_for == 25, "failure redecode");
  }
  for (const auto& [name, dead] : std::vector<std::pair<std::string, bool>>{
           {"mark-me-down", false}, {"mark-me-down-dead", true}}) {
    auto m = ceph::make_message<MOSDMarkMeDown>(f, 7, addrs(6800), 45, true, dead);
    auto front = emit(root, name, m.get(), mon_features, MSG_OSD_MARK_ME_DOWN, 4, 3);
    auto d = redecode<MOSDMarkMeDown>(*m, front);
    require(d->version == 45 && d->target_osd == 7 && d->target_addrs == addrs(6800) && d->epoch == 45 &&
            d->request_ack && d->down_and_dead == dead, "mark-me-down redecode");
  }
  {
    auto m = ceph::make_message<MOSDMarkMeDead>(f, 7, 46);
    auto front = emit(root, "mark-me-dead", m.get(), mon_features, MSG_OSD_MARK_ME_DEAD, 1, 1);
    auto d = redecode<MOSDMarkMeDead>(*m, front);
    require(d->version == 46 && d->target_osd == 7 && d->epoch == 46, "mark-me-dead redecode");
  }
  {
    auto m = ceph::make_message<MOSDFull>(47, CEPH_OSD_NEARFULL | CEPH_OSD_BACKFILLFULL);
    auto front = emit(root, "full", m.get(), mon_features, MSG_OSD_FULL, 1, 1);
    auto d = redecode<MOSDFull>(*m, front);
    require(d->version == 47 && d->map_epoch == 47 && d->state == (CEPH_OSD_NEARFULL | CEPH_OSD_BACKFILLFULL), "full redecode");
  }
  {
    auto m = ceph::make_message<MOSDBeacon>(48, 30, utime_t(1700000100, 7), 300);
    m->pgs = {pg(1, 0), pg(1, 3), pg(2, 0x1f)};
    auto front = emit(root, "beacon", m.get(), mon_features, MSG_OSD_BEACON, 3, 1);
    auto d = redecode<MOSDBeacon>(*m, front);
    require(d->version == 48 && d->pgs.size() == 3 && d->min_last_epoch_clean == 30 &&
            d->last_purged_snaps_scrub == utime_t(1700000100, 7) && d->osd_beacon_report_interval == 300, "beacon redecode");
  }
  {
    auto m = ceph::make_message<MOSDPGTemp>(49);
    m->pg_temp[pg(1, 2)] = {7, 3};
    m->pg_temp[pg(1, 5)] = {};
    m->pg_temp[pg(3, 1)] = {4, 7, 2};
    m->forced = true;
    auto front = emit(root, "pg-temp", m.get(), mon_features, MSG_OSD_PGTEMP, 2, 1);
    auto d = redecode<MOSDPGTemp>(*m, front);
    require(d->version == 49 && d->map_epoch == 49 && d->pg_temp.size() == 3 && d->forced, "pg-temp redecode");
  }
  {
    auto m = ceph::make_message<MOSDPGCreated>(pg(4, 9));
    auto front = emit(root, "pg-created", m.get(), mon_features, MSG_OSD_PG_CREATED, 1, 1);
    require(redecode<MOSDPGCreated>(*m, front)->pgid == pg(4, 9), "pg-created redecode");
  }
  {
    auto m = ceph::make_message<MOSDPGReadyToMerge>(pg(4, 3), eversion_t(50, 1001), eversion_t(51, 1002), 52, 53, false, 54);
    auto front = emit(root, "pg-ready-to-merge", m.get(), mon_features, MSG_OSD_PG_READY_TO_MERGE, 1, 1);
    auto d = redecode<MOSDPGReadyToMerge>(*m, front);
    require(d->version == 54 && d->pgid == pg(4, 3) && d->source_version == eversion_t(50, 1001) &&
            d->target_version == eversion_t(51, 1002) && d->last_epoch_started == 52 && d->last_epoch_clean == 53 &&
            !d->ready, "ready-to-merge redecode");
  }
  {
    auto m = ceph::make_message<MMonGetPurgedSnaps>(10, 20);
    auto front = emit(root, "get-purged-snaps", m.get(), mon_features, MSG_MON_GET_PURGED_SNAPS, 1, 1);
    auto d = redecode<MMonGetPurgedSnaps>(*m, front);
    require(d->start == 10 && d->last == 20, "get-purged-snaps redecode");
  }
  {
    auto m = ceph::make_message<MMonSubscribe>();
    m->hostname = "go-osd";
    m->what["osdmap"].start = 42;
    m->what["osdmap"].flags = 0;
    m->what["osd_pg_creates"].start = 0;
    m->what["osd_pg_creates"].flags = 0;
    m->what["mgrmap"].start = 0;
    m->what["mgrmap"].flags = CEPH_SUBSCRIBE_ONETIME;
    auto front = emit(root, "subscribe", m.get(), mon_features, CEPH_MSG_MON_SUBSCRIBE, 3, 1);
    auto d = redecode<MMonSubscribe>(*m, front);
    require(d->hostname == "go-osd" && d->what.size() == 3 && d->what["osdmap"].start == 42, "subscribe redecode");
  }
}

void received_messages(const std::filesystem::path& root) {
  using ceph::encode;
  const uuid_d f = fsid();
  {
    auto m = ceph::make_message<MMonGetPurgedSnapsReply>(10, 20);
    snap_interval_set_t a, b, c;
    a.insert(snapid_t(2), 3);
    a.insert(snapid_t(9), 1);
    b.insert(snapid_t(4), 2);
    c.insert(snapid_t(100), 50);
    m->purged_snaps[11][1] = a;
    m->purged_snaps[11][3] = b;
    m->purged_snaps[15][1] = c;
    m->purged_snaps[16];
    auto front = emit(root, "purged-snaps-reply", m.get(), mon_features, MSG_MON_GET_PURGED_SNAPS_REPLY, 1, 1);
    auto d = redecode<MMonGetPurgedSnapsReply>(*m, front);
    require(d->start == 10 && d->last == 20 && d->purged_snaps.size() == 3, "purged snaps reply redecode");
  }
  {
    auto m = ceph::make_message<MOSDPGCreate2>(60);
    m->pgs[spg_t(pg(1, 2), shard_id_t::NO_SHARD)] = std::make_pair(epoch_t(55), utime_t(1700000200, 8));
    m->pgs[spg_t(pg(2, 1), shard_id_t(1))] = std::make_pair(epoch_t(56), utime_t(1700000300, 9));
    pg_history_t history(55, utime_t(1700000200, 8));
    history.last_epoch_started = 57;
    m->pg_extra[spg_t(pg(1, 2), shard_id_t::NO_SHARD)] = std::make_pair(history, PastIntervals());
    auto front = emit(root, "pg-create2", m.get(), mon_features, MSG_OSD_PG_CREATE2, 2, 1);
    auto d = redecode<MOSDPGCreate2>(*m, front);
    require(d->epoch == 60 && d->pgs.size() == 2 && d->pg_extra.size() == 1 &&
            d->pg_extra.begin()->second.first.last_epoch_started == 57, "pg-create2 redecode");
    ceph::buffer::list hbl, pbl;
    encode(history, hbl);
    encode(PastIntervals(), pbl);
    write(root / "pg-create2.history.bin", hbl.to_str());
    write(root / "pg-create2.past_intervals.bin", pbl.to_str());
  }
  for (auto [name, repair, deep] : std::vector<std::tuple<std::string, bool, bool>>{
           {"scrub2", true, false}, {"scrub2-plain", false, false}, {"scrub2-deep", false, true}}) {
    std::vector<spg_t> pgs{spg_t(pg(1, 2)), spg_t(pg(2, 1), shard_id_t(2))};
    auto m = ceph::make_message<MOSDScrub2>(f, 61, pgs, repair, deep);
    auto front = emit(root, name, m.get(), mon_features, MSG_OSD_SCRUB2, 1, 1);
    auto d = redecode<MOSDScrub2>(*m, front);
    require(d->fsid == f && d->epoch == 61 && d->scrub_pgs == pgs && d->repair == repair && d->deep == deep, "scrub2 redecode");
  }
  for (const auto& [name, features, version, options] : std::vector<std::tuple<std::string, uint64_t, unsigned, uint8_t>>{
           {"force-recovery", all_features, 2, OFR_RECOVERY | OFR_CANCEL},
           {"force-recovery-set", all_features, 2, OFR_RECOVERY},
           {"force-backfill", all_features, 2, OFR_BACKFILL},
           {"force-backfill-cancel", all_features, 2, OFR_BACKFILL | OFR_CANCEL},
           {"force-recovery-v1", all_features & ~CEPH_FEATUREMASK_SERVER_MIMIC, 1, OFR_RECOVERY | OFR_CANCEL}}) {
    std::vector<spg_t> pgs{spg_t(pg(1, 2)), spg_t(pg(3, 4))};
    auto m = ceph::make_message<MOSDForceRecovery>(f, pgs, options);
    auto front = emit(root, name, m.get(), features, MSG_OSD_FORCE_RECOVERY, version, version);
    auto d = redecode<MOSDForceRecovery>(*m, front);
    require(d->fsid == f && d->forced_pgs == pgs && d->options == options, "force recovery redecode");
  }
}

void pings(const std::filesystem::path& root) {
  const uuid_d f = fsid();
  using namespace std::chrono;
  const ceph::signedspan ms = seconds(12) + nanoseconds(345);
  const ceph::signedspan mss = seconds(13) + nanoseconds(678);
  struct Case {
    std::string name;
    uint8_t op;
    ceph::signedspan ping, send;
    uint32_t min_size;
    std::optional<ceph::signedspan> delta;
  };
  const std::vector<Case> cases{
      {"ping-padded", MOSDPing::PING, ms, mss, 2000, ceph::signedspan(nanoseconds(1500000))},
      {"ping-plain", MOSDPing::PING, ms, mss, 0, std::nullopt},
      {"ping-reply", MOSDPing::PING_REPLY, ms, mss, 2000, ceph::signedspan(-nanoseconds(2500000))},
      {"you-died", MOSDPing::YOU_DIED, -ms, -mss, 64, std::nullopt},
  };
  std::string last_front;
  boost::intrusive_ptr<MOSDPing> last;
  for (const auto& c : cases) {
    auto m = ceph::make_message<MOSDPing>(f, 70, c.op, utime_t(1700000400, 11), c.ping, c.send, 65, c.min_size, c.delta);
    auto front = emit(root, c.name, m.get(), all_features, MSG_OSD_PING, 5, 4);
    auto d = redecode<MOSDPing>(*m, front);
    require(d->fsid == f && d->map_epoch == 70 && d->op == c.op && d->ping_stamp == utime_t(1700000400, 11) &&
            d->mono_ping_stamp == c.ping && d->mono_send_stamp == c.send && d->up_from == 65 &&
            d->delta_ub == c.delta && d->min_message_size == std::max<uint32_t>(c.min_size, 29), "ping redecode");
    if (c.name == "ping-padded") {
      last = m;
      last_front = front;
    }
  }
  refused<MOSDPing>(root, "ping-truncated", *last, last_front.substr(0, 40));
  refused<MOSDPing>(root, "ping-padding-over", *last, last_front.substr(0, last_front.size() - 1));
}

// One rotating OSD secret, ID 7, and nothing else.
struct OneServiceKey : public KeyStore {
  CryptoKey service;
  bool get_secret(const EntityName&, CryptoKey&) const override { return false; }
  bool get_service_secret(uint32_t service_id, uint64_t secret_id, CryptoKey& out) const override {
    if (service_id != CEPH_ENTITY_TYPE_OSD || secret_id != 7) return false;
    out = service;
    return true;
  }
};

CryptoKey key(int type, unsigned char fill, unsigned length, utime_t created = {}) {
  std::string secret(length, char(fill));
  ceph::buffer::ptr p(secret.data(), secret.size());
  return CryptoKey(type, created, p);
}
std::string encoded(const CryptoKey& k) {
  ceph::buffer::list bl;
  k.encode(bl);
  return bl.to_str();
}
std::string json_string(const std::string& name, const std::string& value) {
  return "\"" + name + "\":\"" + hex(value) + "\"";
}

CephXServiceTicketInfo ticket_info(const CryptoKey& session, const ceph::buffer::list& caps, utime_t expires) {
  CephXServiceTicketInfo info;
  info.ticket.name.set(CEPH_ENTITY_TYPE_OSD, "3");
  info.ticket.global_id = 4242;
  info.ticket.created = utime_t(1700000000, 5);
  info.ticket.expires = expires;
  info.ticket.caps.allow_all = false;
  info.ticket.caps.caps = caps;
  info.ticket.flags = 0;
  info.session_key = session;
  return info;
}

ceph::buffer::list string_caps(const std::string& caps) {
  using ceph::encode;
  ceph::buffer::list bl;
  if (!caps.empty()) encode(caps, bl);
  return bl;
}

std::string sealed(const CephXServiceTicketInfo& info, const CryptoKey& service) {
  std::string error;
  ceph::buffer::list blob;
  encode_encrypt_enc_bl(context, info, service, CEPHX_KEY_USAGE_TICKET_INFO, blob, error);
  require(error.empty(), "native ticket info encryption failed");
  return blob.to_str();
}

std::unique_ptr<CephXAuthorizer> authorizer_for(CephXTicketHandler& handler, const CryptoKey& session, const std::string& blob) {
  handler.session_key = session;
  handler.ticket.secret_id = 7;
  handler.ticket.blob.clear();
  handler.ticket.blob.append(blob);
  handler.have_key_flag = true;
  std::unique_ptr<CephXAuthorizer> a(handler.build_authorizer(4242));
  require(a != nullptr, "native authorizer build failed");
  return a;
}

bool verify(const KeyStore& keys, const ceph::buffer::list& authorizer, size_t secret_length,
            std::unique_ptr<AuthAuthorizerChallenge>* challenge, std::string* secret,
            ceph::buffer::list* reply, CephXServiceTicketInfo* info) {
  auto p = authorizer.cbegin();
  return cephx_verify_authorizer(context, keys, p, secret_length, *info, challenge, secret, reply);
}

// complete runs both native rounds and reports whether the verifier admitted
// the authorizer, with the decoded caps of the admitted ticket.
bool complete(const KeyStore& keys, CephXTicketHandler& handler, CephXAuthorizer& first, CephXServiceTicketInfo* info) {
  std::unique_ptr<AuthAuthorizerChallenge> challenge;
  std::string secret;
  ceph::buffer::list challenge_bl, reply;
  if (verify(keys, first.bl, 64, &challenge, &secret, &challenge_bl, info) || !challenge) return false;
  std::unique_ptr<CephXAuthorizer> client(handler.build_authorizer(4242));
  client->nonce = first.nonce;
  client->base_bl = first.base_bl;
  if (!client->add_challenge(context, challenge_bl)) return false;
  return verify(keys, client->bl, 64, &challenge, &secret, &reply, info);
}

void exchange(const std::filesystem::path& root, const std::string& name, int type, unsigned length) {
  using ceph::decode;
  OneServiceKey keys;
  keys.service = key(type, 0x31, length);
  CryptoKey session = key(type, 0x52, length, utime_t(1700000000, 5));
  const utime_t expires(1700003600, 6);
  const std::string blob = sealed(ticket_info(session, string_caps("allow profile osd"), expires), keys.service);
  CephXTicketHandler handler(context, CEPH_ENTITY_TYPE_OSD);
  auto authorizer = authorizer_for(handler, session, blob);
  const ceph::buffer::list first = authorizer->bl;
  std::string fields = "\"key_type\":" + std::to_string(type) + "," +
                       json_string("service_key", encoded(keys.service)) + "," +
                       json_string("session_key", encoded(session)) + "," +
                       json_string("ticket_blob", blob) + "," +
                       "\"nonce\":" + std::to_string(authorizer->nonce) + "," +
                       json_string("authorizer", first.to_str());
  for (const auto& [mode, secret_length] : std::vector<std::pair<std::string, size_t>>{{"secure", 64}, {"crc", 0}}) {
    std::unique_ptr<AuthAuthorizerChallenge> challenge;
    std::string secret, error;
    ceph::buffer::list challenge_bl;
    CephXServiceTicketInfo info;
    require(!verify(keys, first, secret_length, &challenge, &secret, &challenge_bl, &info) && challenge,
            "native first round did not challenge");
    std::unique_ptr<CephXAuthorizer> client(handler.build_authorizer(4242));
    client->nonce = authorizer->nonce;
    client->base_bl = authorizer->base_bl;
    require(client->add_challenge(context, challenge_bl), "native add_challenge failed");
    const ceph::buffer::list second = client->bl;
    ceph::buffer::list reply;
    require(verify(keys, second, secret_length, &challenge, &secret, &reply, &info), "native response refused");
    require(info.ticket.global_id == 4242 && info.ticket.name.to_str() == "osd.3" && secret.size() == secret_length,
            "native verified ticket differs");
    auto r = reply.cbegin();
    std::string got_secret;
    require(client->verify_reply(r, &got_secret) && got_secret == secret, "native reply verify failed");
    fields += ",\"" + mode + "\":{\"server_challenge\":" +
              std::to_string(static_cast<CephXAuthorizeChallenge*>(challenge.get())->server_challenge) + "," +
              json_string("challenge", challenge_bl.to_str()) + "," + json_string("response", second.to_str()) + "," +
              json_string("reply", reply.to_str()) + "," + json_string("connection_secret", secret) + "}";
  }
  // Authorizers the native verifier refuses in its first round.
  auto le = [](uint64_t v, size_t n) { return std::string(reinterpret_cast<const char*>(&v), n); };
  const std::string text = first.to_str();
  fields += ",\"refusals\":{";
  bool comma = false;
  for (const auto& [case_name, altered] : std::vector<std::pair<std::string, std::string>>{
           {"service_mgr", std::string(text).replace(9, 4, le(CEPH_ENTITY_TYPE_MGR, 4))},
           {"unknown_secret", std::string(text).replace(14, 8, le(8, 8))},
           {"other_rotating_secret", authorizer_for(handler, session, sealed(ticket_info(session, string_caps("allow profile osd"), expires), key(type, 0x32, length)))->bl.to_str()}}) {
    ceph::buffer::list bl, reply;
    bl.append(altered);
    std::unique_ptr<AuthAuthorizerChallenge> challenge;
    std::string secret;
    CephXServiceTicketInfo info;
    bool accepted = verify(keys, bl, 64, &challenge, &secret, &reply, &info);
    require(!accepted && !challenge, "native verifier admitted a refusal case");
    fields += std::string(comma ? "," : "") + "\"" + case_name + "\":" + "{" + json_string("authorizer", altered) + "}";
    comma = true;
  }
  fields += "}";
  // Only v20.2.4 admitted all three. Replay its verifier for the retained suite.
  ceph::buffer::list junk;
  junk.append(std::string("\x05\x00\x00\x00ab", 6));
  fields += ",\"admitted\":{";
  comma = false;
  for (const auto& [case_name, caps, when] : std::vector<std::tuple<std::string, ceph::buffer::list, utime_t>>{
           {"expired", string_caps("allow profile osd"), utime_t(1600000000, 0)},
           {"empty_caps", ceph::buffer::list(), expires},
           {"undecodable_caps", junk, expires}}) {
    CephXTicketHandler h(context, CEPH_ENTITY_TYPE_OSD);
    auto a = authorizer_for(h, session, sealed(ticket_info(session, caps, when), keys.service));
    CephXServiceTicketInfo info;
#ifndef MSGR_RETAINED_TENTACLE
    if (case_name != "empty_caps") {
      std::unique_ptr<AuthAuthorizerChallenge> challenge;
      std::string secret;
      ceph::buffer::list reply;
      require(!verify(keys, a->bl, 64, &challenge, &secret, &reply, &info) && !challenge,
              "expected refusal before challenge");
      continue;
    }
#endif
    bool accepted = complete(keys, h, *a, &info);
    require(accepted, "native verifier refused an admitted case");
    bool caps_decode = false;
    std::string decoded;
    try {
      auto p = info.ticket.caps.caps.cbegin();
      decode(decoded, p);
      caps_decode = p.end();
    } catch (const ceph::buffer::error&) {
    }
    fields += std::string(comma ? "," : "") + "\"" + case_name + "\":{" + json_string("authorizer", a->bl.to_str()) +
              ",\"nonce\":" + std::to_string(a->nonce) +
              ",\"caps_length\":" + std::to_string(info.ticket.caps.caps.length()) +
              ",\"caps_decode\":" + (caps_decode ? "true" : "false") +
              ",\"expires\":" + std::to_string(info.ticket.expires.sec()) + "}";
    comma = true;
  }
  fields += "}";
  write(root / (name + ".json"), "{" + fields + "}\n");
  std::cout << name << " exchange verified\n";
}
}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: osd_role_native_encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    require(std::filesystem::create_directory(root), "output directory must be fresh");
    CephInitParameters parameters(CEPH_ENTITY_TYPE_OSD);
    context = common_preinit(parameters, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
    context->_conf.apply_changes(nullptr);
    common_init_finish(context);
    mon_messages(root);
    received_messages(root);
    pings(root);
    exchange(root, "exchange-aes256k", CEPH_CRYPTO_AES256KRB5, 32);
    exchange(root, "exchange-aes", CEPH_CRYPTO_AES, 16);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
