// Development-only wrapper around unchanged Ceph Tentacle v20.2.4 headers
// and ceph-common, commit 7f793731f1b39eb4f465e960113d2363c311b964.
// LGPL-2.1 native implementation is invoked, not copied. No Go wire bytes
// are inputs. Every vector is produced by a fresh native message through the
// canonical Message::encode, and decoded again by a different fresh native
// object whose fields are written as the vector's decoded JSON.
//
// Vectors for the MDS daemon role's inter-rank traffic: every message of the
// MDCache port (MMDSResolve, MMDSResolveAck, MMDSCacheRejoin, MDiscover,
// MDiscoverReply, MDirUpdate, MCacheExpire, MDentryUnlink, MDentryLink,
// MMDSFragmentNotify, MMDSFragmentNotifyAck, MMDSFindIno, MMDSFindInoReply,
// MMDSOpenIno, MMDSOpenInoReply, MMDSSnapUpdate) and of the Migrator port
// (MExportDirDiscover, MExportDirDiscoverAck, MExportDirCancel,
// MExportDirPrep, MExportDirPrepAck, MExportDir, MExportDirAck,
// MExportDirNotify, MExportDirNotifyAck, MExportDirFinish, MExportCaps,
// MExportCapsAck, MGatherCaps), and MMDSMap as MDSRank::send_message_mds
// builds it for a peer. Each is encoded with the MDS-peer session's features
// (the repository's base mask plus UID, PGID64 and MDSENC) and priority
// CEPH_MSG_PRIO_DEFAULT, which the messenger assigns a message whose class
// leaves the priority 0 (AsyncConnection::send_message). Nested
// bufferlists hold native encodings (entity_inst_t client maps,
// client_metadata_t, cap_reconnect_t, string_snap_t, inode_backpointer_t)
// where the stock sender puts them; replica and inode bodies that need a
// live MDCache are native encodings of placeholder values, since the codecs
// carry them raw.
//
// Decoded JSON uses the Go field names of package internal/mds: integers
// as numbers, strings as strings, bufferlists and raw collections as base64
// of their bytes (a raw collection is its complete native encoding), and
// null for an empty bufferlist, collection or list, as the Go codecs decode
// them.
#include "native_features.h"
#include "include/ceph_features.h"
#include "include/ceph_fs.h"
#include "include/filepath.h"
#include "messages/MCacheExpire.h"
#include "messages/MDentryLink.h"
#include "messages/MDentryUnlink.h"
#include "messages/MDirUpdate.h"
#include "messages/MDiscover.h"
#include "messages/MDiscoverReply.h"
#include "messages/MExportCaps.h"
#include "messages/MExportCapsAck.h"
#include "messages/MExportDir.h"
#include "messages/MExportDirAck.h"
#include "messages/MExportDirCancel.h"
#include "messages/MExportDirDiscover.h"
#include "messages/MExportDirDiscoverAck.h"
#include "messages/MExportDirFinish.h"
#include "messages/MExportDirNotify.h"
#include "messages/MExportDirNotifyAck.h"
#include "messages/MExportDirPrep.h"
#include "messages/MExportDirPrepAck.h"
#include "messages/MGatherCaps.h"
#include "messages/MMDSCacheRejoin.h"
#include "messages/MMDSFindIno.h"
#include "messages/MMDSFindInoReply.h"
#include "messages/MMDSFragmentNotify.h"
#include "messages/MMDSFragmentNotifyAck.h"
#include "messages/MMDSMap.h"
#include "messages/MMDSOpenIno.h"
#include "messages/MMDSOpenInoReply.h"
#include "messages/MMDSResolve.h"
#include "messages/MMDSResolveAck.h"
#include "messages/MMDSSnapUpdate.h"
#include "msg/async/frames_v2.h"
#include <cerrno>
#include <cstring>
#include <dirent.h>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace {
using ceph::buffer::list;
const char* fsid_text = "00112233-4455-6677-8899-aabbccddeeff";
// The MDS-peer session mask: the repository's base mask (session.Features:
// NOSRCADDR, SERVER_NAUTILUS, SUBSCRIBE2, MONNAMES, MONENC, MSG_AUTH,
// SERVER_MIMIC, MSGR_KEEPALIVE2, bit 57, MSG_ADDR2, CEPHX_V2) plus UID,
// PGID64 and MDSENC.
const uint64_t peer_features = native_policy::MDSPeerFeatures;
const mds_gid_t gid(4242);

void require(bool condition, const std::string& reason) {
  if (!condition) throw std::runtime_error(reason);
}
void write(const std::filesystem::path& path, const std::string& value) {
  std::ofstream out(path, std::ios::binary);
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out.write(value.data(), value.size());
}
std::string hex(const std::string& input) {
  const char* digits = "0123456789abcdef";
  std::string out;
  for (unsigned char b : input) { out += digits[b >> 4]; out += digits[b & 15]; }
  return out;
}
std::string base64(const std::string& in) {
  static const char* t = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  size_t i = 0;
  for (; i + 2 < in.size(); i += 3) {
    uint32_t v = (uint8_t(in[i]) << 16) | (uint8_t(in[i + 1]) << 8) | uint8_t(in[i + 2]);
    out += t[v >> 18]; out += t[(v >> 12) & 63]; out += t[(v >> 6) & 63]; out += t[v & 63];
  }
  if (i + 1 == in.size()) {
    uint32_t v = uint8_t(in[i]) << 16;
    out += t[v >> 18]; out += t[(v >> 12) & 63]; out += "==";
  } else if (i + 2 == in.size()) {
    uint32_t v = (uint8_t(in[i]) << 16) | (uint8_t(in[i + 1]) << 8);
    out += t[v >> 18]; out += t[(v >> 12) & 63]; out += t[(v >> 6) & 63]; out += '=';
  }
  return out;
}
std::string quote(const std::string& s) {
  std::string out = "\"";
  for (unsigned char c : s) {
    if (c == '"' || c == '\\') { out += '\\'; out += char(c); }
    else if (c < 0x20 || c >= 0x7f) {
      char buf[8];
      std::snprintf(buf, sizeof(buf), "\\u%04x", c);
      require(c < 0x80, "non-ASCII fixture string");
      out += buf;
    } else out += char(c);
  }
  return out + "\"";
}

// J builds one JSON object with keys in insertion order.
struct J {
  std::string body;
  J& raw(const std::string& k, const std::string& v) {
    if (!body.empty()) body += ",";
    body += quote(k) + ":" + v;
    return *this;
  }
  J& u(const std::string& k, uint64_t v) { return raw(k, std::to_string(v)); }
  J& i(const std::string& k, int64_t v) { return raw(k, std::to_string(v)); }
  J& b(const std::string& k, bool v) { return raw(k, v ? "true" : "false"); }
  J& s(const std::string& k, const std::string& v) { return raw(k, quote(v)); }
  J& bytes(const std::string& k, const list& v) { return raw(k, v.length() ? quote(base64(v.to_str())) : "null"); }
  // coll writes a raw collection: its complete native encoding, or null
  // when it is empty.
  template<class C>
  J& coll(const std::string& k, const C& c) {
    list bl;
    encode(c, bl);
    return c.empty() ? raw(k, "null") : bytes(k, bl);
  }
  template<class C>
  J& coll_features(const std::string& k, const C& c, uint64_t features) {
    list bl;
    encode(c, bl, features);
    return c.empty() ? raw(k, "null") : bytes(k, bl);
  }
  std::string str() const { return "{" + body + "}"; }
};
template<class C, class F>
std::string array(const C& items, F f) {
  if (items.empty()) return "null";
  std::string out = "[";
  for (const auto& item : items) {
    if (out.size() > 1) out += ",";
    out += f(item);
  }
  return out + "]";
}
std::string dirfrag(const dirfrag_t& df) { return J().u("Ino", df.ino).u("Frag", uint32_t(df.frag)).str(); }
std::string path(const filepath& p) { return J().u("Ino", p.get_ino()).s("Path", p.get_path()).str(); }
std::string reqid(const metareqid_t& r) {
  return J().raw("Name", J().u("Type", r.name.type()).i("Num", r.name.num()).str()).u("TID", r.tid).str();
}
std::string authority(const std::pair<__s32, __s32>& a) { return J().i("First", a.first).i("Second", a.second).str(); }
std::string backpointer(const inode_backpointer_t& b) {
  return J().u("DirIno", b.dirino).s("Name", b.dname).u("Version", b.version).str();
}
std::string ranks(const std::set<int32_t>& r) {
  return array(r, [](int32_t v) { return std::to_string(v); });
}
template<class T>
list encoded(const T& value) {
  list bl;
  encode(value, bl);
  return bl;
}
list text(const std::string& s) {
  list bl;
  bl.append(s);
  return bl;
}
uuid_d fsid() {
  uuid_d u;
  require(u.parse(fsid_text), "fsid parse");
  return u;
}

// Fixture values, distinct per field.
const dirfrag_t df_a(inodeno_t(0x10000000001ULL), frag_t(0x800000, 1));
const dirfrag_t df_b(inodeno_t(0x10000000002ULL), frag_t());
const dirfrag_t df_c(inodeno_t(0x10000000002ULL), frag_t(0, 1));
const dirfrag_t df_d(inodeno_t(0x1), frag_t());
// df_e sorts before df_a (frag_t orders by value, then bits) although its
// encoded frag is larger, so the sets and maps below that hold both check
// the receiver's key order against the native one.
const dirfrag_t df_e(inodeno_t(0x10000000001ULL), frag_t(0, 2));
const metareqid_t req_a(entity_name_t::CLIENT(4100), 17);
const metareqid_t req_b(entity_name_t::MDS(1), 3);
const metareqid_t req_c(entity_name_t::CLIENT(-5), 2);
const filepath dir_path("dir/sub", inodeno_t(1));
const vinodeno_t vino_a(inodeno_t(0x10000000003ULL), CEPH_NOSNAP);
const vinodeno_t vino_b(inodeno_t(0x10000000003ULL), snapid_t(5));

entity_inst_t inst(int64_t client, const char* addr) {
  entity_addr_t a;
  require(a.parse(addr), "fixture address parse");
  return entity_inst_t(entity_name_t::CLIENT(client), a);
}
std::map<client_t, entity_inst_t> client_map() {
  return {{client_t(-5), inst(-5, "v2:[2001:db8::7]:0/31")}, {client_t(4100), inst(4100, "any:192.0.2.9:0/77")}};
}
std::map<client_t, client_metadata_t> client_metadata() {
  client_metadata_t meta(client_metadata_t::kv_map_t{{"hostname", "client-host"}, {"root", "/"}},
                         feature_bitset_t(std::vector<size_t>{1, 5, 70}),
                         metric_spec_t(feature_bitset_t(std::vector<size_t>{0, 2})));
  return {{client_t(4100), meta}};
}

std::string emit(const std::filesystem::path& root, const std::string& name, Message* message,
                 unsigned type, unsigned version, unsigned compat, uint64_t tid) {
  require(message->empty_payload(), "producer must start with an empty payload: " + name);
  require(message->get_priority() == 0, "class sets its own priority: " + name);
  require(message->get_tid() == tid, "header tid differs: " + name);
  message->set_seq(1);
  message->set_priority(CEPH_MSG_PRIO_DEFAULT);
  message->encode(peer_features, MSG_CRC_ALL, true);
  const auto& h = message->get_header();
  const auto& footer = message->get_footer();
  require(h.type == type && h.version == version && h.compat_version == compat &&
          h.tid == tid && h.middle_len == 0 && h.data_len == 0, "native envelope differs: " + name);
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
  write(root / (name + ".middle.bin"), message->get_middle().to_str());
  write(root / (name + ".data.bin"), message->get_data().to_str());
  std::cout << name << " type=" << type << " v=" << version << " compat=" << compat
            << " tid=" << tid << " front=" << uint32_t(h.front_len) << "\n";
  return message->get_payload().to_str();
}

std::string with_tid(uint64_t tid, const std::string& object) {
  return "{\"TID\":" + std::to_string(tid) + (object == "{}" ? "" : "," + object.substr(1, object.size() - 2)) + "}";
}

template<class T>
boost::intrusive_ptr<T> redecode(const Message& source, const std::string& front) {
  auto decoded = ceph::make_message<T>();
  decoded->set_header(source.get_header());
  list copy;
  copy.append(front);
  decoded->set_payload(copy);
  decoded->decode_payload();
  return decoded;
}

// produce encodes message, decodes it with a fresh T, re-encodes the decoded
// T and requires the same front, and writes fields(decoded) as the JSON.
template<class T>
void produce(const std::filesystem::path& root, const std::string& name, boost::intrusive_ptr<T> message,
            unsigned type, unsigned version, unsigned compat, uint64_t tid,
            std::function<std::string(const T&)> fields) {
  auto front = emit(root, name, message.get(), type, version, compat, tid);
  auto d = redecode<T>(*message, front);
  d->clear_payload();
  d->set_tid(tid);
  d->Message::encode(peer_features, MSG_CRC_ALL, true);
  require(d->get_payload().to_str() == front, "native re-encode differs: " + name);
  auto again = redecode<T>(*message, front);
  write(root / (name + ".decoded.json"), with_tid(again->get_tid(), fields(*again)) + "\n");
}

void cache(const std::filesystem::path& root) {
  {
    auto m = ceph::make_message<MMDSResolve>();
    m->add_subtree_bound(df_a, df_c);
    m->add_subtree_bound(df_a, df_b);
    m->add_subtree(df_d);
    m->add_subtree(df_e);
    m->add_ambiguous_import(df_b, {df_a});
    m->add_peer_request(req_a, true);
    list caps = encoded(std::map<inodeno_t, std::string>{{inodeno_t(0x10000000003ULL), "inode caps"}});
    m->add_peer_request(req_c, caps);
    // Table types TABLE_SNAP (1) and TABLE_ANCHOR (0), mds/mds_table_types.h.
    m->add_table_commits(1, {version_t(5), version_t(9)});
    m->add_table_commits(0, {});
    produce<MMDSResolve>(root, "resolve", m, MSG_MDS_RESOLVE, 1, 1, 0, [](const MMDSResolve& r) {
      auto subtrees = [](const std::map<dirfrag_t, std::vector<dirfrag_t>>& s) {
        return array(s, [](const auto& e) {
          return J().raw("Root", dirfrag(e.first)).raw("Bounds", array(e.second, dirfrag)).str();
        });
      };
      require(r.peer_requests.size() == 2 && r.table_clients.size() == 2, "native resolve decode differs");
      return J().raw("Subtrees", subtrees(r.subtrees)).raw("AmbiguousImports", subtrees(r.ambiguous_imports))
                             .coll("PeerRequests", r.peer_requests).coll("TableClients", r.table_clients).str();
    });
  }
  {
    auto m = ceph::make_message<MMDSResolveAck>();
    m->add_commit(req_b);
    m->commit[req_a] = text("rollback blob");
    m->add_abort(req_b);
    m->add_abort(req_c);
    produce<MMDSResolveAck>(root, "resolve-ack", m, MSG_MDS_RESOLVEACK, 1, 1, 0, [](const MMDSResolveAck& r) {
      return J().raw("Commit", array(r.commit, [](const auto& e) {
                             return J().raw("ReqID", reqid(e.first)).bytes("Data", e.second).str();
                           })).raw("Abort", array(r.abort, reqid)).str();
    });
  }
  auto rejoin_fields = [](const MMDSCacheRejoin& r) {
    return J().i("Op", r.op)
        .coll("StrongInodes", r.strong_inodes).bytes("InodeBase", r.inode_base)
        .bytes("InodeLocks", r.inode_locks).coll("InodeScatterlocks", r.inode_scatterlocks)
        .coll("AuthpinnedInodes", r.authpinned_inodes).coll("FrozenAuthpinInodes", r.frozen_authpin_inodes)
        .coll("XlockedInodes", r.xlocked_inodes).coll("WrlockedInodes", r.wrlocked_inodes)
        .coll("CapExports", r.cap_exports).coll_features("ClientMap", r.client_map, peer_features)
        .bytes("ImportedCaps", r.imported_caps).coll("StrongDirfrags", r.strong_dirfrags)
        .coll("DirfragBases", r.dirfrag_bases).coll("Weak", r.weak)
        .coll("WeakDirfrags", r.weak_dirfrags).coll("WeakInodes", r.weak_inodes)
        .coll("StrongDentries", r.strong_dentries).coll("AuthpinnedDentries", r.authpinned_dentries)
        .coll("XlockedDentries", r.xlocked_dentries).coll("ClientMetadataMap", r.client_metadata_map).str();
  };
  {
    auto m = ceph::make_message<MMDSCacheRejoin>(MMDSCacheRejoin::OP_STRONG);
    using R = MMDSCacheRejoin;
    m->strong_inodes[vino_a] = R::inode_strong(7, 0x15, 1, 2, 3);
    m->strong_inodes[vino_b] = R::inode_strong(8, 0, 4, 5, 6);
    encode(inodeno_t(0x10000000003ULL), m->inode_base);
    encode(snapid_t(CEPH_NOSNAP), m->inode_base);
    encode(text("inode base"), m->inode_base);
    encode(inodeno_t(0x10000000003ULL), m->inode_locks);
    encode(snapid_t(CEPH_NOSNAP), m->inode_locks);
    encode(__u32(7), m->inode_locks);
    encode(text("inode locks"), m->inode_locks);
    m->inode_scatterlocks[inodeno_t(0x10000000003ULL)] = R::lock_bls{text("file"), text("nest"), text("dft")};
    m->authpinned_inodes[vino_a] = {R::peer_reqid(req_a, 2), R::peer_reqid(req_b, 3)};
    m->frozen_authpin_inodes[vino_b] = R::peer_reqid(req_c, 4);
    m->xlocked_inodes[vino_a][-1] = R::peer_reqid(req_a, 5);
    m->xlocked_inodes[vino_a][CEPH_LOCK_IFILE] = R::peer_reqid(req_b, 6);
    m->wrlocked_inodes[vino_b][CEPH_LOCK_INEST] = {R::peer_reqid(req_c, 7)};
    list flock = text("flock");
    m->cap_exports[inodeno_t(0x10000000003ULL)][client_t(4100)] =
        cap_reconnect_t(99, inodeno_t(1), "dir/file", 0x55, 0xd5, inodeno_t(1), snapid_t(4), flock);
    m->client_map = client_map();
    m->imported_caps = encoded(std::map<inodeno_t, std::string>{{inodeno_t(0x10000000004ULL), "imported"}});
    m->strong_dirfrags[df_a] = R::dirfrag_strong(9, 1);
    m->strong_dirfrags[df_b] = R::dirfrag_strong(10, 2);
    m->strong_dirfrags[df_e] = R::dirfrag_strong(13, 0);
    m->dirfrag_bases[df_a] = text("dirfrag base");
    m->weak[inodeno_t(0x10000000001ULL)][string_snap_t("a", snapid_t(5))] = R::dn_weak(snapid_t(2), inodeno_t(0x10000000005ULL));
    m->weak[inodeno_t(0x10000000001ULL)][string_snap_t("a", CEPH_NOSNAP)] = R::dn_weak(snapid_t(6), inodeno_t(0x10000000006ULL));
    m->weak_dirfrags = {df_a, df_c, df_e};
    m->weak_inodes = {vino_a, vino_b, vinodeno_t(inodeno_t(0x10000000004ULL), snapid_t(3))};
    m->strong_dentries[df_a][string_snap_t("b", CEPH_NOSNAP)] =
        R::dn_strong(snapid_t(2), "alt-b", inodeno_t(0x10000000007ULL), inodeno_t(0), 0, 11, 1);
    m->strong_dentries[df_a][string_snap_t("c", CEPH_NOSNAP)] =
        R::dn_strong(snapid_t(3), "", inodeno_t(0), inodeno_t(0x10000000008ULL), DT_REG, 12, 2);
    m->authpinned_dentries[df_b][string_snap_t("d", CEPH_NOSNAP)] = {R::peer_reqid(req_a, 8)};
    m->xlocked_dentries[df_c][string_snap_t("e", snapid_t(9))] = R::peer_reqid(req_b, 9);
    m->client_metadata_map = client_metadata();
    produce<MMDSCacheRejoin>(root, "cache-rejoin-strong", m, MSG_MDS_CACHEREJOIN, 2, 1, 0, rejoin_fields);
  }
  produce<MMDSCacheRejoin>(root, "cache-rejoin-ack", ceph::make_message<MMDSCacheRejoin>(MMDSCacheRejoin::OP_ACK),
                          MSG_MDS_CACHEREJOIN, 2, 1, 0, rejoin_fields);
  auto discover = [] {
    filepath want("sub/leaf", inodeno_t(0));
    auto m = ceph::make_message<MDiscover>(inodeno_t(0x10000000001ULL), frag_t(0x800000, 1), snapid_t(CEPH_NOSNAP),
                                           want, false, true);
    m->set_tid(77);
    return m;
  };
  produce<MDiscover>(root, "discover", discover(), MSG_MDS_DISCOVER, 1, 1, 77, [](const MDiscover& d) {
    return J().u("BaseIno", d.get_base_ino()).u("BaseFrag", uint32_t(d.get_base_dir_frag()))
                            .u("SnapID", d.get_snapid()).raw("Want", path(d.get_want()))
                            .b("WantBaseDir", d.wants_base_dir()).b("PathLocked", d.is_path_locked()).str();
  });
  {
    auto request = discover();
    auto m = ceph::make_message<MDiscoverReply>(*request);
    m->set_flag_error_dn("missing");
    m->set_dir_auth_hint(1);
    m->mark_unsolicited();
    m->starts_with = MDiscoverReply::INODE;
    m->trace = encoded(std::map<std::string, inodeno_t>{{"leaf", inodeno_t(0x10000000009ULL)}});
    produce<MDiscoverReply>(root, "discover-reply", m, MSG_MDS_DISCOVERREPLY, 2, 2, 77, [](const MDiscoverReply& r) {
      return J().u("BaseIno", r.get_base_ino()).u("BaseFrag", uint32_t(r.get_base_dir_frag()))
                              .b("WantedBaseDir", r.get_wanted_base_dir()).b("PathLocked", r.is_path_locked())
                              .u("WantedSnapID", r.get_wanted_snapid()).b("ErrorDentry", r.is_flag_error_dn())
                              .b("ErrorDir", r.is_flag_error_dir()).s("ErrorDentryName", r.get_error_dentry())
                              .i("DirAuthHint", r.get_dir_auth_hint()).b("Unsolicited", r.is_unsolicited())
                              .u("StartsWith", r.starts_with).bytes("Trace", r.trace).str();
    });
  }
  {
    filepath p = dir_path;
    auto m = ceph::make_message<MDirUpdate>(mds_rank_t(1), df_a, 2, std::set<int32_t>{0, 2}, p, true);
    produce<MDirUpdate>(root, "dir-update", m, MSG_MDS_DIRUPDATE, 1, 1, 0, [](const MDirUpdate& u) {
      // discover is protected; should_discover() is discover > tried_discover,
      // so counting the mutable tried_discover up to it recovers the field.
      int32_t discover = 0;
      while (u.should_discover()) {
        u.inc_tried_discover();
        require(++discover <= 64, "native dir update discover out of range");
      }
      return J().i("FromMDS", u.get_source_mds()).raw("DirFrag", dirfrag(u.get_dirfrag()))
                             .i("DirRep", u.get_dir_rep()).i("Discover", discover)
                             .raw("DirRepBy", ranks(u.get_dir_rep_by())).raw("Path", path(u.get_path())).str();
    });
  }
  {
    auto m = ceph::make_message<MCacheExpire>(1);
    m->add_inode(df_d, vino_a, 3);
    m->add_inode(df_d, vino_b, 4);
    m->add_dir(df_d, df_b, 5);
    m->add_dir(df_d, df_a, 9);
    m->add_dir(df_d, df_e, 10);
    m->add_dentry(df_d, df_a, "z", CEPH_NOSNAP, 6);
    m->add_dentry(df_d, df_a, "y", snapid_t(8), 7);
    m->add_dentry(df_a, df_c, "x", CEPH_NOSNAP, 8);
    m->add_dentry(df_e, df_e, "w", CEPH_NOSNAP, 11);
    produce<MCacheExpire>(root, "cache-expire", m, MSG_MDS_CACHEEXPIRE, 1, 1, 0, [](const MCacheExpire& e) {
      return J().i("From", e.get_from()).raw("Realms", array(e.realms, [](const auto& r) {
        const auto& realm = r.second;
        return J().raw("Root", dirfrag(r.first))
            .raw("Inodes", array(realm.inodes, [](const auto& i) {
              return J().u("Ino", i.first.ino).u("Snap", i.first.snapid).u("Nonce", i.second).str();
            }))
            .raw("Dirs", array(realm.dirs, [](const auto& i) {
              return J().raw("DirFrag", dirfrag(i.first)).u("Nonce", i.second).str();
            }))
            .raw("Dentries", array(realm.dentries, [](const auto& ds) {
              return J().raw("DirFrag", dirfrag(ds.first)).raw("Dentries", array(ds.second, [](const auto& dn) {
                return J().s("Name", dn.first.first).u("Last", dn.first.second).u("Nonce", dn.second).str();
              })).str();
            })).str();
      })).str();
    });
  }
  {
    auto m = ceph::make_message<MDentryUnlink>(df_a, "victim");
    m->straybl = encoded(std::map<std::string, inodeno_t>{{"stray", inodeno_t(0x600)}});
    m->snapbl = text("never encoded");
    produce<MDentryUnlink>(root, "dentry-unlink", m, MSG_MDS_DENTRYUNLINK, 1, 1, 0, [](const MDentryUnlink& u) {
      return J().raw("DirFrag", dirfrag(u.get_dirfrag())).s("Name", u.get_dn()).bytes("Stray", u.straybl).str();
    });
  }
  {
    auto m = ceph::make_message<MDentryLink>(df_d, df_a, "linked", true);
    m->bl = encoded(std::map<std::string, inodeno_t>{{"replica", inodeno_t(0x1000000000aULL)}});
    produce<MDentryLink>(root, "dentry-link", m, MSG_MDS_DENTRYLINK, 1, 1, 0, [](const MDentryLink& l) {
      return J().raw("Subtree", dirfrag(l.get_subtree())).raw("DirFrag", dirfrag(l.get_dirfrag()))
                             .s("Name", l.get_dn()).b("IsPrimary", l.get_is_primary()).bytes("Replica", l.bl).str();
    });
  }
  {
    auto m = ceph::make_message<MMDSFragmentNotify>(df_a, -2, 91);
    m->mark_ack_wanted();
    m->basebl = text("fragment base");
    produce<MMDSFragmentNotify>(root, "fragment-notify", m, MSG_MDS_FRAGMENTNOTIFY, 2, 1, 91, [](const MMDSFragmentNotify& n) {
      return J().raw("BaseDirFrag", dirfrag(n.get_base_dirfrag())).i("Bits", n.get_bits())
                              .bytes("Base", n.basebl).b("AckWanted", n.is_ack_wanted()).str();
    });
  }
  produce<MMDSFragmentNotifyAck>(root, "fragment-notify-ack", ceph::make_message<MMDSFragmentNotifyAck>(df_c, 3, 91),
                                MSG_MDS_FRAGMENTNOTIFYACK, 1, 1, 91, [](const MMDSFragmentNotifyAck& n) {
    return J().raw("BaseDirFrag", dirfrag(n.get_base_dirfrag())).i("Bits", n.get_bits()).str();
  });
  produce<MMDSFindIno>(root, "find-ino", ceph::make_message<MMDSFindIno>(15, inodeno_t(0x1000000000bULL)),
                      MSG_MDS_FINDINO, 1, 1, 0, [](const MMDSFindIno& f) {
    return J().u("RequestTID", f.tid).u("Ino", f.ino).str();
  });
  {
    auto m = ceph::make_message<MMDSFindInoReply>(15);
    m->path = filepath("dir/found", inodeno_t(1));
    produce<MMDSFindInoReply>(root, "find-ino-reply", m, MSG_MDS_FINDINOREPLY, 1, 1, 0, [](const MMDSFindInoReply& f) {
      return J().u("RequestTID", f.tid).raw("Path", path(f.path)).str();
    });
  }
  std::vector<inode_backpointer_t> ancestors{inode_backpointer_t(inodeno_t(0x10000000001ULL), "leaf", 12),
                                             inode_backpointer_t(inodeno_t(1), "dir", 4)};
  produce<MMDSOpenIno>(root, "open-ino", ceph::make_message<MMDSOpenIno>(33, inodeno_t(0x1000000000cULL), &ancestors),
                      MSG_MDS_OPENINO, 1, 1, 33, [](const MMDSOpenIno& o) {
    return J().u("Ino", o.ino).raw("Ancestors", array(o.ancestors, backpointer)).str();
  });
  {
    auto m = ceph::make_message<MMDSOpenInoReply>(33, inodeno_t(0x1000000000cULL), mds_rank_t(2), -ENOENT);
    m->ancestors = ancestors;
    produce<MMDSOpenInoReply>(root, "open-ino-reply", m, MSG_MDS_OPENINOREPLY, 1, 1, 33, [](const MMDSOpenInoReply& o) {
      return J().u("Ino", o.ino).raw("Ancestors", array(o.ancestors, backpointer))
                              .i("Hint", o.hint).i("Error", o.error).str();
    });
  }
  {
    auto m = ceph::make_message<MMDSSnapUpdate>(inodeno_t(0x1000000000dULL), version_t(44), CEPH_SNAP_OP_SPLIT);
    m->snap_blob = encoded(std::map<snapid_t, std::string>{{snapid_t(3), "snap"}});
    produce<MMDSSnapUpdate>(root, "snap-update", m, MSG_MDS_SNAPUPDATE, 1, 1, 44, [](const MMDSSnapUpdate& s) {
      return J().u("Ino", s.get_ino()).i("SnapOp", s.get_snap_op()).bytes("SnapBlob", s.snap_blob).str();
    });
  }
}

void migrator(const std::filesystem::path& root) {
  const uint64_t tid = 101;
  {
    filepath p = dir_path;
    produce<MExportDirDiscover>(root, "export-dir-discover", ceph::make_message<MExportDirDiscover>(df_a, p, mds_rank_t(0), tid),
                               MSG_MDS_EXPORTDIRDISCOVER, 1, 1, tid, [=](const MExportDirDiscover& m) {
      return J().i("From", m.get_source_mds()).raw("DirFrag", dirfrag(m.get_dirfrag()))
                               .raw("Path", path(m.get_path())).str();
    });
  }
  produce<MExportDirDiscoverAck>(root, "export-dir-discover-ack", ceph::make_message<MExportDirDiscoverAck>(df_a, tid, false),
                                MSG_MDS_EXPORTDIRDISCOVERACK, 1, 1, tid, [=](const MExportDirDiscoverAck& m) {
    return J().raw("DirFrag", dirfrag(m.get_dirfrag())).b("Success", m.is_success()).str();
  });
  produce<MExportDirCancel>(root, "export-dir-cancel", ceph::make_message<MExportDirCancel>(df_a, tid),
                           MSG_MDS_EXPORTDIRCANCEL, 1, 1, tid, [=](const MExportDirCancel& m) {
    return J().raw("DirFrag", dirfrag(m.get_dirfrag())).str();
  });
  {
    auto m = ceph::make_message<MExportDirPrep>(df_a, tid);
    m->basedir = text("base dir replica");
    m->add_bound(df_c);
    m->add_bound(df_b);
    list t1 = text("trace one"), t2 = text("trace two");
    m->add_trace(t1);
    m->add_trace(t2);
    m->add_bystander(3);
    m->add_bystander(1);
    produce<MExportDirPrep>(root, "export-dir-prep", m, MSG_MDS_EXPORTDIRPREP, 1, 1, tid, [=](const MExportDirPrep& p) {
      std::set<int32_t> by(p.get_bystanders().begin(), p.get_bystanders().end());
      return J().raw("DirFrag", dirfrag(p.get_dirfrag())).bytes("BaseDir", p.basedir)
                               .raw("Bounds", array(p.get_bounds(), dirfrag))
                               .raw("Traces", array(p.traces, [](const list& t) { return quote(base64(t.to_str())); }))
                               .raw("Bystanders", ranks(by)).str();
    });
  }
  produce<MExportDirPrepAck>(root, "export-dir-prep-ack", ceph::make_message<MExportDirPrepAck>(df_a, true, tid),
                            MSG_MDS_EXPORTDIRPREPACK, 1, 1, tid, [=](const MExportDirPrepAck& m) {
    return J().raw("DirFrag", dirfrag(m.get_dirfrag())).b("Success", m.is_success()).str();
  });
  {
    auto m = ceph::make_message<MExportDir>(df_a, tid);
    m->add_export(df_c);
    m->add_export(df_b);
    m->export_data = text("exported metadata");
    // Migrator::export_go_synced: the client map with the up features,
    // then the client metadata map.
    encode(client_map(), m->client_map, peer_features);
    encode(client_metadata(), m->client_map);
    produce<MExportDir>(root, "export-dir", m, MSG_MDS_EXPORTDIR, 1, 1, tid, [=](const MExportDir& e) {
      return J().raw("DirFrag", dirfrag(e.dirfrag)).raw("Bounds", array(e.bounds, dirfrag))
                               .bytes("ExportData", e.export_data).bytes("ClientMap", e.client_map).str();
    });
  }
  {
    auto m = ceph::make_message<MExportDirAck>(df_a, tid);
    m->imported_caps = encoded(std::map<inodeno_t, std::string>{{inodeno_t(0x1000000000eULL), "caps"}});
    produce<MExportDirAck>(root, "export-dir-ack", m, MSG_MDS_EXPORTDIRACK, 1, 1, tid, [=](const MExportDirAck& a) {
      return J().raw("DirFrag", dirfrag(a.get_dirfrag())).bytes("ImportedCaps", a.imported_caps).str();
    });
  }
  {
    auto m = ceph::make_message<MExportDirNotify>(df_a, tid, true, std::pair<__s32, __s32>(0, CDIR_AUTH_UNKNOWN),
                                                  std::pair<__s32, __s32>(0, 1));
    std::list<dirfrag_t> bounds{df_c, df_b};
    m->copy_bounds(bounds);
    produce<MExportDirNotify>(root, "export-dir-notify", m, MSG_MDS_EXPORTDIRNOTIFY, 1, 1, tid, [=](const MExportDirNotify& n) {
      return J().raw("Base", dirfrag(n.get_dirfrag())).b("Ack", n.wants_ack())
                               .raw("OldAuth", authority(n.get_old_auth())).raw("NewAuth", authority(n.get_new_auth()))
                               .raw("Bounds", array(n.get_bounds(), dirfrag)).str();
    });
  }
  produce<MExportDirNotifyAck>(root, "export-dir-notify-ack",
                              ceph::make_message<MExportDirNotifyAck>(df_a, tid, std::pair<__s32, __s32>(1, CDIR_AUTH_UNKNOWN)),
                              MSG_MDS_EXPORTDIRNOTIFYACK, 1, 1, tid, [=](const MExportDirNotifyAck& n) {
    return J().raw("DirFrag", dirfrag(n.get_dirfrag())).raw("NewAuth", authority(n.get_new_auth())).str();
  });
  produce<MExportDirFinish>(root, "export-dir-finish", ceph::make_message<MExportDirFinish>(df_a, true, tid),
                           MSG_MDS_EXPORTDIRFINISH, 1, 1, tid, [=](const MExportDirFinish& f) {
    return J().raw("DirFrag", dirfrag(f.get_dirfrag())).b("Last", f.is_last()).str();
  });
  {
    auto m = ceph::make_message<MExportCaps>();
    m->ino = inodeno_t(0x1000000000fULL);
    m->cap_bl = encoded(std::map<client_t, std::string>{{client_t(4100), "exported cap"}});
    m->client_map = client_map();
    m->client_metadata_map = client_metadata();
    produce<MExportCaps>(root, "export-caps", m, MSG_MDS_EXPORTCAPS, 2, 1, 0, [](const MExportCaps& c) {
      return J().u("Ino", c.ino).bytes("Caps", c.cap_bl).coll_features("ClientMap", c.client_map, peer_features)
                             .coll("ClientMetadata", c.client_metadata_map).str();
    });
  }
  {
    auto m = ceph::make_message<MExportCapsAck>(inodeno_t(0x1000000000fULL));
    m->cap_bl = encoded(std::map<client_t, uint64_t>{{client_t(4100), 99}});
    produce<MExportCapsAck>(root, "export-caps-ack", m, MSG_MDS_EXPORTCAPSACK, 1, 1, 0, [](const MExportCapsAck& a) {
      return J().u("Ino", a.ino).bytes("Caps", a.cap_bl).str();
    });
  }
  {
    auto m = ceph::make_message<MGatherCaps>();
    m->ino = inodeno_t(0x10000000010ULL);
    produce<MGatherCaps>(root, "gather-caps", m, MSG_MDS_GATHERCAPS, 1, 1, 0, [](const MGatherCaps& g) {
      return J().u("Ino", g.ino).str();
    });
  }
}

// PeerMap is a two-rank MDSMap as a peer rank holds it: rank 1 up:active.
struct PeerMap : MDSMap {
  PeerMap() : MDSMap(MDSMap::create_null_mdsmap()) {
    mds_info_t info;
    info.global_id = gid;
    info.name = "go-a1";
    info.rank = 1;
    info.inc = 3;
    info.state = MDSMap::STATE_ACTIVE;
    info.state_seq = 5;
    entity_addr_t a;
    require(a.parse("v2:192.0.2.7:6800/9"), "fixture address parse");
    info.addrs.v = {a};
    info.mds_features = 0x3fff;
    info.join_fscid = FS_CLUSTER_ID_NONE;
    info.compat = MDSMap::get_compat_set_default();
    mds_info[gid] = info;
    epoch = 23;
    enabled = true;
    fs_name = "cephfs";
    max_mds = 2;
    in = {0, 1};
    up[1] = gid;
  }
};

void peer_map(const std::filesystem::path& root) {
  const PeerMap map;
  // MDSRank::send_message_mds: make_message<MMDSMap>(fsid, *mdsmap), no
  // map_fs_name.
  auto m = ceph::make_message<MMDSMap>(fsid(), map);
  auto front = emit(root, "mdsmap-peer", m.get(), CEPH_MSG_MDS_MAP, 2, 1, 0);
  require(HAVE_FEATURE(peer_features, SERVER_NAUTILUS) && (peer_features & CEPH_FEATURE_PGID64) &&
          (peer_features & CEPH_FEATURE_MDSENC) && (peer_features & CEPH_FEATURE_MSG_ADDR2),
          "peer features would re-encode the MDSMap");
  list full;
  map.encode(full, -1);
  auto d = redecode<MMDSMap>(*m, front);
  require(d->get_encoded().contents_equal(full), "MMDSMap re-encoded the map for an MDS peer");
  MDSMap got;
  got.decode(d->get_encoded());
  require(d->fsid == fsid() && d->get_epoch() == 23 && got.get_epoch() == 23 && got.get_mds_info().size() == 1 &&
          got.get_mds_info_gid(gid).rank == 1 && d->map_fs_name.empty(), "native peer MDSMap decode differs");
  write(root / "mdsmap-peer.decoded.json",
        J().u("epoch", got.get_epoch()).s("map_fs_name", d->map_fs_name).s("encoded_map_hex", hex(d->get_encoded().to_str())).str() + "\n");
}
}

int main(int argc, char** argv) {
  try {
    if (argc != 2) throw std::runtime_error("usage: mds_peer_native_encoder OUTPUT_DIR");
    const std::filesystem::path root(argv[1]);
    std::filesystem::create_directories(root);
    require(uint32_t(df_a.frag) == 0x01800000 && uint32_t(df_c.frag) == 0x01000000 &&
            uint32_t(df_e.frag) == 0x02000000 && df_e < df_a, "fixture frag encoding");
    cache(root);
    migrator(root);
    peer_map(root);
    return 0;
  } catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
  }
}
