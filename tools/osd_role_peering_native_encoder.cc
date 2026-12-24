// Development-only wrapper around unchanged Ceph Tentacle v20.2.4 headers
// and ceph-common, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// LGPL-2.1 native implementation is invoked, not copied. No Go wire bytes
// are inputs. Every message vector is produced by a fresh native message
// through the canonical Message::encode and decoded again by a different
// fresh native object whose fields are checked before the vector is written.
//
// Vectors for the OSD role's cluster session (internal/osdrole part 2,
// peering and replication), encoded for CEPH_FEATURES_ALL, the features two
// stock Tentacle OSDs negotiate, or, for the nested forms a pinned encoder
// selects by a feature, for that mask without the selecting bit:
// - peering: MOSDPGNotify2, MOSDPGQuery2 (INFO and LOG), MOSDPGInfo2 with
//   neither, either and both of the lease and lease ack, MOSDPGLog with and
//   without a lease, MOSDPGTrim, MOSDPGLease, MOSDPGLeaseAck, MOSDPGRemove.
// - replication: MOSDRepOp with the ObjectStore transaction in the middle
//   and data segments (aligned Tentacle transaction) and in data only (a
//   transaction encoded without SERVER_TENTACLE), with and without hit-set
//   history and a temporary object; MOSDRepOpReply built by its native
//   constructor from a request whose sender and target shards differ;
//   MOSDPGPCT; MOSDPGUpdateLogMissing and its reply.
// - erasure-coded sub-operations: MOSDECSubOpWrite (ECSubWrite 5/1, and 4/1
//   without SERVER_TENTACLE), MOSDECSubOpWriteReply, MOSDECSubOpRead
//   (ECSubRead 3/2 only: the 2/1 form written without OSD_FADVISE_FLAGS
//   keeps pair extents that the pinned decoder reads as tuples, so no pinned
//   decoder reads it and no Tentacle peer writes it) and
//   MOSDECSubOpReadReply (ECSubReadReply 2/2, and 1/1 without
//   SERVER_TENTACLE).
// - trace: no native encoder of the pinned build writes a nonzero
//   blkin_trace_info (Message::encode_trace writes zeros without an
//   initialized trace), so each "-trace" vector is the native encoding with
//   the trace bytes replaced by nonzero IDs, decoded again natively.
// The nested structures the Go side carries raw are written beside the
// vectors as "<name>.structure.bin", encoded natively. All values are
// synthetic constants; none belongs to a cluster.
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"
#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDPGInfo2.h"
#include "messages/MOSDPGLease.h"
#include "messages/MOSDPGLeaseAck.h"
#include "messages/MOSDPGLog.h"
#include "messages/MOSDPGNotify2.h"
#include "messages/MOSDPGPCT.h"
#include "messages/MOSDPGQuery2.h"
#include "messages/MOSDPGRemove.h"
#include "messages/MOSDPGTrim.h"
#include "messages/MOSDPGUpdateLogMissing.h"
#include "messages/MOSDPGUpdateLogMissingReply.h"
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepOpReply.h"
#include "msg/async/frames_v2.h"
#include "os/Transaction.h"
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace {
CephContext* context = nullptr;
const uint64_t all_features = CEPH_FEATURES_ALL;
// Without SERVER_TENTACLE: only bit 50 is cleared, so every incarnation-2
// feature sharing bit 57 (SERVER_OCTOPUS among them) stays present.
const uint64_t no_tentacle = CEPH_FEATURES_ALL & ~(1ULL << 50);
const pg_t pg_ec(3, 6), pg_rep(0x15, 5);

void require(bool condition, const std::string& reason) {
  if (!condition) throw std::runtime_error(reason);
}
void write(const std::filesystem::path& path, const std::string& value) {
  std::ofstream out(path, std::ios::binary);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out.write(value.data(), value.size());
}
ceph::buffer::list bytes(const std::string& s) {
  ceph::buffer::list bl;
  bl.append(s);
  return bl;
}
ceph::signedspan span(int64_t nanoseconds) {
  return ceph::signedspan(std::chrono::nanoseconds(nanoseconds));
}
hobject_t object(const std::string& name, const std::string& key, uint32_t hash, int64_t pool, const std::string& ns) {
  return hobject_t(object_t(name), key, CEPH_NOSNAP, hash, pool, ns);
}
void structure(const std::filesystem::path& root, const std::string& name, const ceph::buffer::list& bl) {
  require(bl.length() != 0, "empty structure: " + name);
  write(root / (name + ".structure.bin"), bl.to_str());
  std::cout << name << " structure=" << bl.length() << "\n";
}

// write_vector writes the msgr2 message header of source and the given
// front, middle and data segments.
void write_vector(const std::filesystem::path& root, const std::string& name, const Message& source,
                  const ceph::buffer::list& front, const ceph::buffer::list& middle, const ceph::buffer::list& data) {
  const auto& h = source.get_header();
  ceph_msg_header2 h2{};
  h2.seq = h.seq; h2.tid = h.tid; h2.type = h.type;
  h2.priority = h.priority; h2.version = h.version; h2.data_off = h.data_off;
  h2.ack_seq = 3; h2.flags = source.get_footer().flags;
  h2.compat_version = h.compat_version; h2.reserved = h.reserved;
  ceph::buffer::list f = front, m = middle, d = data;
  auto frame = ceph::msgr::v2::MessageFrame::Encode(h2, f, m, d);
  write(root / (name + ".header.bin"),
        std::string(reinterpret_cast<const char*>(&frame.header()), sizeof(frame.header())));
  write(root / (name + ".front.bin"), front.to_str());
  write(root / (name + ".middle.bin"), middle.to_str());
  write(root / (name + ".data.bin"), data.to_str());
  std::cout << name << " type=" << h.type << " v=" << h.version << " compat=" << h.compat_version
            << " priority=" << h.priority << " front=" << front.length() << " middle=" << middle.length()
            << " data=" << data.length() << "\n";
}

// emit encodes message for features and checks its envelope. A message
// whose constructor or stock sender set no priority goes out with the
// messenger's default send priority (AsyncConnection::send_message), which
// for a stock OSD is CEPH_MSG_PRIO_DEFAULT.
void emit(const std::filesystem::path& root, const std::string& name, Message* message, uint64_t features,
          unsigned type, unsigned version, unsigned compat, uint64_t tid, unsigned priority) {
  require(message->empty_payload(), "producer must start with an empty payload");
  message->set_seq(1);
  message->set_tid(tid);
  if (!message->get_priority()) message->set_priority(CEPH_MSG_PRIO_DEFAULT);
  message->encode(features, MSG_CRC_ALL, true);
  const auto& h = message->get_header();
  require(h.type == type && h.version == version && h.compat_version == compat && h.priority == priority &&
          h.middle_len == message->get_middle().length() && h.data_len == message->get_data().length(),
          "native envelope differs: " + name);
  write_vector(root, name, *message, message->get_payload(), message->get_middle(), message->get_data());
}

template<class T>
boost::intrusive_ptr<T> redecode_front(const Message& source, const ceph::buffer::list& payload) {
  auto decoded = ceph::make_message<T>();
  decoded->set_header(source.get_header());
  ceph::buffer::list front = payload, middle = source.get_middle(), data = source.get_data();
  decoded->set_payload(front);
  decoded->set_middle(middle);
  decoded->set_data(data);
  decoded->decode_payload();
  return decoded;
}

template<class T>
boost::intrusive_ptr<T> redecode(const Message& source) {
  return redecode_front<T>(source, source.get_payload());
}

// emit_trace writes the vector of an already emitted message with its
// blkin_trace_info at offset replaced by nonzero IDs and checks that a fresh
// native decoder accepts it.
template<class T>
void emit_trace(const std::filesystem::path& root, const std::string& name, const Message& source, size_t offset,
                const std::function<void(T&)>& check) {
  std::string front = source.get_payload().to_str();
  require(offset + 24 <= front.size(), "trace offset: " + name);
  for (size_t i = 0; i < 24; ++i) require(front[offset + i] == 0, "native trace is not empty: " + name);
  const uint64_t ids[3] = {0x0102030405060708ULL, 0x1112131415161718ULL, 0x2122232425262728ULL};
  for (int i = 0; i < 3; ++i) {
    for (int b = 0; b < 8; ++b) front[offset + 8 * i + b] = char((ids[i] >> (8 * b)) & 0xff);
  }
  ceph::buffer::list patched = bytes(front);
  auto decoded = redecode_front<T>(source, patched);
  check(*decoded);
  write_vector(root, name, source, patched, source.get_middle(), source.get_data());
}

pg_history_t history() {
  pg_history_t h;
  h.epoch_created = 10;
  h.same_interval_since = 30;
  return h;
}

pg_info_t info_ec() {
  pg_info_t i(spg_t(pg_ec, shard_id_t(2)));
  i.last_update = i.last_complete = eversion_t(40, 7);
  i.history = history();
  return i;
}

pg_info_t info_rep() {
  pg_info_t i(spg_t(pg_rep, shard_id_t::NO_SHARD));
  i.last_update = i.last_complete = eversion_t(44, 12);
  i.history = history();
  return i;
}

const pg_lease_t lease(span(1500000000), span(3250000000), span(16000000000));
const pg_lease_ack_t lease_ack(span(3250000000));
const osd_reqid_t client_reqid(entity_name_t::CLIENT(4123), 7, 0x1122);

bool same_shard(const pg_shard_t& s, int osd, int shard) {
  return s.osd == osd && int(s.shard) == shard;
}

void peering(const std::filesystem::path& root) {
  {
    ceph::buffer::list bl;
    info_ec().encode(bl);
    structure(root, "info-ec", bl);
  }
  {
    ceph::buffer::list bl;
    info_rep().encode(bl);
    structure(root, "info-rep", bl);
  }
  {
    ceph::buffer::list bl;
    history().encode(bl);
    structure(root, "history", bl);
  }
  {
    ceph::buffer::list bl;
    PastIntervals().encode(bl);
    structure(root, "past-intervals", bl);
  }
  {
    spg_t spg(pg_ec, shard_id_t(1));
    auto m = ceph::make_message<MOSDPGNotify2>(
        spg, pg_notify_t(shard_id_t(1), shard_id_t(2), 40, 41, info_ec(), PastIntervals(), PG_FEATURE_CLASSIC_ALL));
    emit(root, "notify2", m.get(), all_features, MSG_OSD_PG_NOTIFY2, 1, 1, 0, CEPH_MSG_PRIO_HIGH);
    auto d = redecode<MOSDPGNotify2>(*m);
    require(d->spgid == spg && d->notify.query_epoch == 40 && d->notify.epoch_sent == 41 && int(d->notify.to) == 1 &&
            int(d->notify.from) == 2 && d->notify.pg_features == PG_FEATURE_CLASSIC_ALL &&
            d->notify.info.last_update == eversion_t(40, 7), "notify2 redecode");
  }
  for (auto [name, query, epoch] : std::vector<std::tuple<std::string, pg_query_t, epoch_t>>{
           {"query2-info", pg_query_t(pg_query_t::INFO, shard_id_t(2), shard_id_t(1), history(), 42), 42},
           {"query2-log", pg_query_t(pg_query_t::LOG, shard_id_t(2), shard_id_t(1), eversion_t(40, 7), history(), 43), 43}}) {
    spg_t spg(pg_ec, shard_id_t(2));
    auto m = ceph::make_message<MOSDPGQuery2>(spg, query);
    emit(root, name, m.get(), all_features, MSG_OSD_PG_QUERY2, 1, 1, 0, CEPH_MSG_PRIO_HIGH);
    auto d = redecode<MOSDPGQuery2>(*m);
    require(d->spgid == spg && d->query.type == query.type && d->query.since == query.since &&
            d->query.epoch_sent == epoch && int(d->query.to) == 2 && int(d->query.from) == 1 &&
            d->query.history.same_interval_since == 30, name + " redecode");
  }
  for (auto [name, l, a] : std::vector<std::tuple<std::string, std::optional<pg_lease_t>, std::optional<pg_lease_ack_t>>>{
           {"info2", std::nullopt, std::nullopt}, {"info2-lease", lease, std::nullopt},
           {"info2-lease-ack", std::nullopt, lease_ack}, {"info2-both", lease, lease_ack}}) {
    spg_t spg(pg_rep, shard_id_t::NO_SHARD);
    auto m = ceph::make_message<MOSDPGInfo2>(spg, info_rep(), 45, 44, l, a);
    emit(root, name, m.get(), all_features, MSG_OSD_PG_INFO2, 1, 1, 0, CEPH_MSG_PRIO_HIGH);
    auto d = redecode<MOSDPGInfo2>(*m);
    require(d->spgid == spg && d->epoch_sent == 45 && d->min_epoch == 44 && d->lease.has_value() == l.has_value() &&
            d->lease_ack.has_value() == a.has_value() && d->info.last_update == eversion_t(44, 12), name + " redecode");
    if (l) require(d->lease->readable_until == lease.readable_until && d->lease->interval == lease.interval, name + " lease");
    if (a) require(d->lease_ack->readable_until_ub == lease_ack.readable_until_ub, name + " lease ack");
  }
  for (auto [name, l] : std::vector<std::pair<std::string, std::optional<pg_lease_t>>>{{"log", std::nullopt}, {"log-lease", lease}}) {
    auto m = ceph::make_message<MOSDPGLog>(shard_id_t(1), shard_id_t(0), 46, info_rep(), 45);
    m->log.head = eversion_t(44, 12);
    m->log.tail = eversion_t(40, 2);
    m->missing.add(object("missing-obj", "", 0x00001234, 5, ""), eversion_t(44, 11), eversion_t(40, 3), false);
    m->lease = l;
    if (!l) {
      ceph::buffer::list log, missing;
      m->log.encode(log);
      m->missing.encode(missing, all_features);
      structure(root, "log.log", log);
      structure(root, "log.missing", missing);
    }
    emit(root, name, m.get(), all_features, MSG_OSD_PG_LOG, 6, 6, 0, CEPH_MSG_PRIO_HIGH);
    auto d = redecode<MOSDPGLog>(*m);
    require(d->get_epoch() == 46 && d->get_query_epoch() == 45 && int(d->to) == 1 && int(d->from) == 0 &&
            d->get_spg() == spg_t(pg_rep, shard_id_t(1)) && d->log.head == eversion_t(44, 12) &&
            d->missing.get_items().size() == 1 && d->lease.has_value() == l.has_value(), name + " redecode");
  }
  {
    spg_t spg(pg_ec, shard_id_t(1));
    auto m = ceph::make_message<MOSDPGTrim>(47, spg, eversion_t(46, 20));
    emit(root, "trim", m.get(), all_features, MSG_OSD_PG_TRIM, 2, 2, 0, CEPH_MSG_PRIO_DEFAULT);
    auto d = redecode<MOSDPGTrim>(*m);
    require(d->epoch == 47 && d->pgid == spg && d->trim_to == eversion_t(46, 20), "trim redecode");
  }
  {
    spg_t spg(pg_rep, shard_id_t::NO_SHARD);
    auto m = ceph::make_message<MOSDPGLease>(48, spg, pg_lease_t(span(-250000000), span(3250000000), span(16000000000)));
    emit(root, "lease", m.get(), all_features, MSG_OSD_PG_LEASE, 1, 1, 0, CEPH_MSG_PRIO_DEFAULT);
    auto d = redecode<MOSDPGLease>(*m);
    require(d->get_map_epoch() == 48 && d->get_spg() == spg, "lease redecode");
  }
  {
    spg_t spg(pg_rep, shard_id_t::NO_SHARD);
    auto m = ceph::make_message<MOSDPGLeaseAck>(48, spg, lease_ack);
    emit(root, "lease-ack", m.get(), all_features, MSG_OSD_PG_LEASE_ACK, 1, 1, 0, CEPH_MSG_PRIO_DEFAULT);
    auto d = redecode<MOSDPGLeaseAck>(*m);
    require(d->get_map_epoch() == 48 && d->get_spg() == spg, "lease ack redecode");
  }
  {
    std::vector<spg_t> pgs{spg_t(pg_rep, shard_id_t::NO_SHARD), spg_t(pg_ec, shard_id_t(2))};
    auto m = ceph::make_message<MOSDPGRemove>(49, pgs);
    emit(root, "remove", m.get(), all_features, MSG_OSD_PG_REMOVE, 3, 3, 0, CEPH_MSG_PRIO_DEFAULT);
    auto d = redecode<MOSDPGRemove>(*m);
    require(d->get_epoch() == 49 && d->pg_list.size() == 2 && d->pg_list[1] == spg_t(pg_ec, shard_id_t(2)), "remove redecode");
  }
}

pg_log_entry_t log_entry(int op, const hobject_t& oid, eversion_t version, eversion_t prior, version_t user) {
  return pg_log_entry_t(op, oid, version, prior, user, client_reqid, utime_t(1700000000, 5), 0);
}

const hobject_t rep_object = object("go-obj", "", 0x8c3d2115, 5, "ns");
const hobject_t ec_object = object("ec-obj", "", 0x0fa1b2c3, 6, "");

boost::intrusive_ptr<MOSDRepOp> repop(bool aligned) {
  auto m = ceph::make_message<MOSDRepOp>(client_reqid, pg_shard_t(1, shard_id_t::NO_SHARD), spg_t(pg_rep, shard_id_t::NO_SHARD),
                                         rep_object, CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, 50, 48, 0x7788, eversion_t(50, 13));
  std::vector<pg_log_entry_t> entries{log_entry(pg_log_entry_t::MODIFY, rep_object, eversion_t(50, 13), eversion_t(44, 12), 13)};
  ceph::encode(entries, m->logbl);
  m->pg_stats.version = eversion_t(50, 13);
  m->pg_stats.reported_epoch = 50;
  m->pg_trim_to = eversion_t(40, 2);
  m->pg_committed_to = eversion_t(50, 12);
  coll_t coll(spg_t(pg_rep, shard_id_t::NO_SHARD));
  ceph::buffer::list p, d;
  if (aligned) {
    // A Tentacle-format transaction whose page-aligned write data is encoded
    // separately: metadata in the middle segment, data in the data segment.
    m->new_temp_oid = object("temp_go-obj", "", 0x8c3d2115, 5, "ns");
    pg_hit_set_history_t hit_set;
    hit_set.current_last_update = eversion_t(50, 13);
    m->updated_hit_set_history = hit_set;
    ceph::os::Transaction t(all_features);
    t.write(coll, ghobject_t(rep_object), 0, 8192, bytes(std::string(8192, '\x42')));
    t.encode(p, d, all_features);
    require(d.length() != 0, "aligned transaction has no data buffer");
    m->set_txn_payload(p);
    m->set_data(d);
  } else {
    // A transaction encoded for peers without SERVER_TENTACLE: everything
    // in the data segment and an empty middle (generate_subop).
    ceph::os::Transaction t;
    t.write(coll, ghobject_t(rep_object), 4096, 5, bytes("hello"));
    t.encode(p, d, no_tentacle);
    require(d.length() == 0, "pre-Tentacle transaction wrote a data buffer");
    m->set_data(p);
  }
  return m;
}

void check_repop(MOSDRepOp& d, bool aligned) {
  d.finish_decode();
  require(d.get_tid() == 0x7788 && d.map_epoch == 50 && d.min_epoch == 48 && d.reqid == client_reqid &&
          d.pgid == spg_t(pg_rep, shard_id_t::NO_SHARD) && d.poid == rep_object &&
          d.acks_wanted == (CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK) && d.version == eversion_t(50, 13) &&
          d.pg_trim_to == eversion_t(40, 2) && d.pg_committed_to == eversion_t(50, 12) &&
          same_shard(d.from, 1, -1) && d.updated_hit_set_history.has_value() == aligned &&
          (d.get_middle().length() != 0) == aligned && d.logbl.length() != 0, "repop redecode");
  // The transaction decodes natively from the middle when it is not empty,
  // else from data (ReplicatedBackend::do_repop).
  ceph::os::Transaction t;
  auto p = d.get_middle().cbegin();
  auto data = d.get_data().cbegin();
  t.decode(d.get_middle().length() != 0 ? p : data, data);
  require(!t.empty(), "repop transaction redecode");
}

void replication(const std::filesystem::path& root) {
  for (bool aligned : {true, false}) {
    auto m = repop(aligned);
    const std::string name = aligned ? "repop-middle" : "repop-data";
    if (aligned) {
      ceph::buffer::list logbl = m->logbl, stats, new_temp, discard_temp, hit_set;
      m->pg_stats.encode(stats);
      m->new_temp_oid.encode(new_temp);
      m->discard_temp_oid.encode(discard_temp);
      m->updated_hit_set_history->encode(hit_set);
      structure(root, "repop.logbl", logbl);
      structure(root, "repop.pg-stats", stats);
      structure(root, "repop.new-temp", new_temp);
      structure(root, "repop.no-temp", discard_temp);
      structure(root, "repop.hit-set", hit_set);
    }
    emit(root, name, m.get(), all_features, MSG_OSD_REPOP, 3, 1, 0x7788, CEPH_MSG_PRIO_DEFAULT);
    auto d = redecode<MOSDRepOp>(*m);
    check_repop(*d, aligned);
    if (!aligned) {
      emit_trace<MOSDRepOp>(root, "repop-trace", *m, 8, [](MOSDRepOp& t) { check_repop(t, false); });
    }
  }
  {
    // The reply's PG carries the request sender's shard (0), not the
    // request's target shard (2); its own sender is the replying shard.
    auto req = ceph::make_message<MOSDRepOp>(client_reqid, pg_shard_t(1, shard_id_t(0)), spg_t(pg_ec, shard_id_t(2)), ec_object,
                                             CEPH_OSD_FLAG_ACK | CEPH_OSD_FLAG_ONDISK, 51, 49, 0x99aa, eversion_t(51, 1));
    auto m = ceph::make_message<MOSDRepOpReply>(req.get(), pg_shard_t(4, shard_id_t(2)), 0, 52, req->get_min_epoch(), CEPH_OSD_FLAG_ONDISK);
    m->set_last_complete_ondisk(eversion_t(51, 1));
    m->set_priority(CEPH_MSG_PRIO_HIGH);
    emit(root, "repop-reply", m.get(), all_features, MSG_OSD_REPOPREPLY, 2, 1, 0x99aa, CEPH_MSG_PRIO_HIGH);
    auto check = [](MOSDRepOpReply& d) {
      d.finish_decode();
      require(d.get_tid() == 0x99aa && d.map_epoch == 52 && d.min_epoch == 49 && d.reqid == client_reqid &&
              d.pgid == spg_t(pg_ec, shard_id_t(0)) && d.ack_type == CEPH_OSD_FLAG_ONDISK && d.result == 0 &&
              d.last_complete_ondisk == eversion_t(51, 1) && same_shard(d.from, 4, 2), "repop reply redecode");
    };
    auto d = redecode<MOSDRepOpReply>(*m);
    check(*d);
    emit_trace<MOSDRepOpReply>(root, "repop-reply-trace", *m, 8, check);
  }
  {
    spg_t spg(pg_rep, shard_id_t::NO_SHARD);
    auto m = ceph::make_message<MOSDPGPCT>(spg, 53, 51, eversion_t(53, 20));
    emit(root, "pct", m.get(), all_features, MSG_OSD_PG_PCT, 1, 1, 0, CEPH_MSG_PRIO_DEFAULT);
    auto d = redecode<MOSDPGPCT>(*m);
    require(d->map_epoch == 53 && d->min_epoch == 51 && d->pgid == spg && d->pg_committed_to == eversion_t(53, 20), "pct redecode");
  }
  {
    mempool::osd_pglog::list<pg_log_entry_t> entries;
    entries.push_back(log_entry(pg_log_entry_t::MODIFY, ec_object, eversion_t(54, 30), eversion_t(51, 1), 30));
    entries.push_back(log_entry(pg_log_entry_t::DELETE, ec_object, eversion_t(54, 31), eversion_t(54, 30), 31));
    int index = 0;
    for (const auto& entry : entries) {
      ceph::buffer::list bl;
      entry.encode(bl);
      structure(root, "update-log-missing.entry" + std::to_string(index++), bl);
    }
    spg_t spg(pg_ec, shard_id_t(1));
    auto m = ceph::make_message<MOSDPGUpdateLogMissing>(entries, spg, shard_id_t(0), 54, 52, 0x55aa, eversion_t(40, 2), eversion_t(54, 30));
    emit(root, "update-log-missing", m.get(), all_features, MSG_OSD_PG_UPDATE_LOG_MISSING, 3, 1, 0, CEPH_MSG_PRIO_DEFAULT);
    auto d = redecode<MOSDPGUpdateLogMissing>(*m);
    require(d->map_epoch == 54 && d->min_epoch == 52 && d->pgid == spg && int(d->from) == 0 && d->rep_tid == 0x55aa &&
            d->entries.size() == 2 && d->pg_trim_to == eversion_t(40, 2) && d->pg_committed_to == eversion_t(54, 30),
            "update log missing redecode");
  }
  {
    spg_t spg(pg_ec, shard_id_t(0));
    auto m = ceph::make_message<MOSDPGUpdateLogMissingReply>(spg, shard_id_t(1), 54, 52, 0x55aa, eversion_t(54, 31));
    m->set_priority(CEPH_MSG_PRIO_HIGH);
    emit(root, "update-log-missing-reply", m.get(), all_features, MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY, 3, 1, 0, CEPH_MSG_PRIO_HIGH);
    auto d = redecode<MOSDPGUpdateLogMissingReply>(*m);
    require(d->map_epoch == 54 && d->min_epoch == 52 && d->pgid == spg && int(d->from) == 1 && d->rep_tid == 0x55aa &&
            d->last_complete_ondisk == eversion_t(54, 31), "update log missing reply redecode");
  }
}

boost::intrusive_ptr<MOSDECSubOpWrite> ec_write() {
  auto m = ceph::make_message<MOSDECSubOpWrite>();
  m->pgid = spg_t(pg_ec, shard_id_t(2));
  m->map_epoch = 55;
  m->min_epoch = 53;
  m->op.from = pg_shard_t(1, shard_id_t(0));
  m->op.tid = 0x6611;
  m->op.reqid = client_reqid;
  m->op.soid = ec_object;
  m->op.stats.version = eversion_t(55, 40);
  m->op.at_version = eversion_t(55, 40);
  m->op.trim_to = eversion_t(40, 2);
  m->op.pg_committed_to = eversion_t(55, 39);
  m->op.log_entries.push_back(log_entry(pg_log_entry_t::MODIFY, ec_object, eversion_t(55, 40), eversion_t(54, 31), 40));
  m->op.t.write(coll_t(spg_t(pg_ec, shard_id_t(2))), ghobject_t(ec_object), 0, 4096, bytes(std::string(4096, '\x37')));
  return m;
}

void check_ec_write(MOSDECSubOpWrite& d) {
  require(d.pgid == spg_t(pg_ec, shard_id_t(2)) && d.map_epoch == 55 && d.min_epoch == 53 && same_shard(d.op.from, 1, 0) &&
          d.op.tid == 0x6611 && d.op.reqid == client_reqid && d.op.soid == ec_object && d.op.at_version == eversion_t(55, 40) &&
          d.op.pg_committed_to == eversion_t(55, 39) && d.op.log_entries.size() == 1 && !d.op.t.empty(), "ec write redecode");
}

boost::intrusive_ptr<MOSDECSubOpRead> ec_read() {
  auto m = ceph::make_message<MOSDECSubOpRead>();
  m->pgid = spg_t(pg_ec, shard_id_t(2));
  m->map_epoch = 56;
  m->min_epoch = 53;
  m->op.from = pg_shard_t(1, shard_id_t(0));
  m->op.tid = 0x6622;
  m->op.to_read[ec_object].push_back(boost::make_tuple(uint64_t(0), uint64_t(4096), uint32_t(0)));
  m->op.attrs_to_read.insert(ec_object);
  m->op.subchunks[ec_object].push_back(std::make_pair(0, 1));
  m->cost = 4096;
  return m;
}

void check_ec_read(MOSDECSubOpRead& d) {
  require(d.pgid == spg_t(pg_ec, shard_id_t(2)) && d.map_epoch == 56 && d.min_epoch == 53 && same_shard(d.op.from, 1, 0) &&
          d.op.tid == 0x6622 && d.op.to_read.size() == 1 && d.op.attrs_to_read.size() == 1 && d.cost == 4096, "ec read redecode");
}

boost::intrusive_ptr<MOSDECSubOpReadReply> ec_read_reply() {
  auto m = ceph::make_message<MOSDECSubOpReadReply>();
  m->pgid = spg_t(pg_ec, shard_id_t(0));
  m->map_epoch = 56;
  m->min_epoch = 53;
  m->op.from = pg_shard_t(3, shard_id_t(2));
  m->op.tid = 0x6622;
  m->op.buffers_read[ec_object].push_back(std::make_pair(uint64_t(0), bytes(std::string(4096, '\x29'))));
  m->op.attrs_read[ec_object]["_"] = bytes("object-info");
  return m;
}

void check_ec_read_reply(MOSDECSubOpReadReply& d) {
  require(d.pgid == spg_t(pg_ec, shard_id_t(0)) && d.map_epoch == 56 && d.min_epoch == 53 && same_shard(d.op.from, 3, 2) &&
          d.op.tid == 0x6622 && d.op.buffers_read.size() == 1 && d.op.buffers_read.begin()->second.front().second.length() == 4096 &&
          d.op.attrs_read.size() == 1, "ec read reply redecode");
}

void erasure(const std::filesystem::path& root) {
  for (auto [name, features] : std::vector<std::pair<std::string, uint64_t>>{{"ec-write", all_features}, {"ec-write-v4", no_tentacle}}) {
    auto m = ec_write();
    ceph::buffer::list p, d;
    m->op.encode(p, d, features);
    structure(root, name + ".op", p);
    emit(root, name, m.get(), features, MSG_OSD_EC_WRITE, 2, 1, 0, CEPH_MSG_PRIO_DEFAULT);
    require((m->get_data().length() != 0) == (features == all_features), name + " data segment");
    auto decoded = redecode<MOSDECSubOpWrite>(*m);
    check_ec_write(*decoded);
    if (features == all_features) {
      emit_trace<MOSDECSubOpWrite>(root, "ec-write-trace", *m, m->get_payload().length() - 24, check_ec_write);
    }
  }
  for (bool applied : {true, false}) {
    auto m = ceph::make_message<MOSDECSubOpWriteReply>();
    m->pgid = spg_t(pg_ec, shard_id_t(0));
    m->map_epoch = 55;
    m->min_epoch = 53;
    m->op.from = pg_shard_t(3, shard_id_t(2));
    m->op.tid = 0x6611;
    m->op.last_complete = eversion_t(55, 40);
    m->op.committed = true;
    m->op.applied = applied;
    m->set_priority(CEPH_MSG_PRIO_HIGH);
    emit(root, applied ? "ec-write-reply" : "ec-write-reply-committed", m.get(), all_features, MSG_OSD_EC_WRITE_REPLY, 2, 1, 0, CEPH_MSG_PRIO_HIGH);
    auto check = [applied](MOSDECSubOpWriteReply& d) {
      require(d.pgid == spg_t(pg_ec, shard_id_t(0)) && d.map_epoch == 55 && d.min_epoch == 53 && same_shard(d.op.from, 3, 2) &&
              d.op.tid == 0x6611 && d.op.last_complete == eversion_t(55, 40) && d.op.committed && d.op.applied == applied, "ec write reply redecode");
    };
    auto d = redecode<MOSDECSubOpWriteReply>(*m);
    check(*d);
    if (applied) emit_trace<MOSDECSubOpWriteReply>(root, "ec-write-reply-trace", *m, m->get_payload().length() - 24, check);
  }
  for (auto [name, features] : std::vector<std::pair<std::string, uint64_t>>{{"ec-read", all_features}}) {
    auto m = ec_read();
    ceph::buffer::list p;
    m->op.encode(p, features);
    structure(root, name + ".op", p);
    emit(root, name, m.get(), features, MSG_OSD_EC_READ, 4, 1, 0, CEPH_MSG_PRIO_DEFAULT);
    auto d = redecode<MOSDECSubOpRead>(*m);
    check_ec_read(*d);
    if (features == all_features) {
      // The trace precedes the 8-byte cost.
      emit_trace<MOSDECSubOpRead>(root, "ec-read-trace", *m, m->get_payload().length() - 32, check_ec_read);
    }
  }
  for (auto [name, features] : std::vector<std::pair<std::string, uint64_t>>{{"ec-read-reply", all_features}, {"ec-read-reply-v1", no_tentacle}}) {
    auto m = ec_read_reply();
    ceph::buffer::list p, d;
    m->op.encode(p, d, features);
    structure(root, name + ".op", p);
    emit(root, name, m.get(), features, MSG_OSD_EC_READ_REPLY, 2, 1, 0, CEPH_MSG_PRIO_DEFAULT);
    require((m->get_data().length() != 0) == (features == all_features), name + " data segment");
    auto decoded = redecode<MOSDECSubOpReadReply>(*m);
    check_ec_read_reply(*decoded);
    if (features == all_features) {
      emit_trace<MOSDECSubOpReadReply>(root, "ec-read-reply-trace", *m, m->get_payload().length() - 24, check_ec_read_reply);
    }
  }
}
}  // namespace

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: osd_role_peering_native_encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    require(std::filesystem::create_directory(root), "output directory must be fresh");
    CephInitParameters parameters(CEPH_ENTITY_TYPE_OSD);
    context = common_preinit(parameters, CODE_ENVIRONMENT_UTILITY, CINIT_FLAG_NO_DEFAULT_CONFIG_FILE);
    context->_conf.apply_changes(nullptr);
    common_init_finish(context);
    peering(root);
    replication(root);
    erasure(root);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
