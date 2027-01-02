#pragma once
// Common offline projection for wrappers using native OSD operations.
#include "native_bytes.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "msg/async/frames_v2.h"
#include <cstring>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <utility>

namespace native_vector {

inline void verify_operations(const std::vector<OSDOp>& encoded,
                              const std::vector<OSDOp>& decoded, bool reply) {
  if (encoded.size() != decoded.size())
    throw std::runtime_error("native decoder changed operation count");
  for (size_t i = 0; i != encoded.size(); ++i) {
    if (std::memcmp(&encoded[i].op, &decoded[i].op, sizeof(ceph_osd_op)) != 0 ||
        (reply && (encoded[i].rval != decoded[i].rval ||
                   encoded[i].outdata.to_str() != decoded[i].outdata.to_str())) ||
        (!reply && encoded[i].indata.to_str() != decoded[i].indata.to_str()))
      throw std::runtime_error("native decoder changed packed union/result/data");
  }
}

inline void project(const std::filesystem::path& root, const std::string& name,
                   Message& message, bool with_middle = false) {
  const auto& header = message.get_header();
  const auto& footer = message.get_footer();
  if (header.front_len != message.get_payload().length() ||
      header.middle_len != message.get_middle().length() ||
      header.data_len != message.get_data().length())
    throw std::runtime_error("native envelope lengths disagree with payloads");
  // Project the fresh native envelope into the native v2 struct, as required
  // by its public MessageFrame API. This does not execute ProtocolV2's live
  // write_message/session path. ACK sequence 3 is another explicit test input.
  ceph_msg_header2 header2{};
  header2.seq = header.seq;
  header2.tid = header.tid;
  header2.type = header.type;
  header2.priority = header.priority;
  header2.version = header.version;
  header2.data_off = header.data_off;
  header2.ack_seq = 3;
  header2.flags = footer.flags;
  header2.compat_version = header.compat_version;
  header2.reserved = header.reserved;
  auto frame = ceph::msgr::v2::MessageFrame::Encode(
      header2, message.get_payload(), message.get_middle(), message.get_data());
  ceph::buffer::list encoded_header;
  encoded_header.append(reinterpret_cast<const char*>(&frame.header()),
                        sizeof(frame.header()));
  if (encoded_header.length() != 41)
    throw std::runtime_error("native v2 message header size changed");
  write_segment(root / (name + ".header.bin"), encoded_header);
  write_segment(root / (name + ".front.bin"), message.get_payload());
  write_segment(root / (name + ".data.bin"), message.get_data());
  if (with_middle) {
    write_segment(root / (name + ".middle.bin"), message.get_middle());
    return;
  }
  std::ofstream metadata(root / (name + ".native-header.json"));
  metadata.exceptions(std::ios::failbit | std::ios::badbit);
  metadata << "{\"type\":" << uint16_t(header.type)
           << ",\"version\":" << uint16_t(header.version)
           << ",\"compat\":" << uint16_t(header.compat_version)
           << ",\"tid\":" << uint64_t(header.tid)
           << ",\"seq\":" << uint64_t(header.seq)
           << ",\"priority\":" << uint16_t(header.priority)
           << ",\"front_len\":" << uint32_t(header.front_len)
           << ",\"middle_len\":" << uint32_t(header.middle_len)
           << ",\"data_len\":" << uint32_t(header.data_len)
           << ",\"data_off\":" << uint16_t(header.data_off)
           << ",\"flags\":" << unsigned(footer.flags)
           << ",\"ack_seq\":" << uint64_t(frame.header().ack_seq)
           << ",\"reserved\":" << uint16_t(header.reserved) << "}\n";
  std::cout << name << "\t" << message.get_payload().length() << "\t"
            << message.get_data().length() << "\n";
}

inline void emit(const std::filesystem::path& root, const std::string& name,
                 Message& message, uint64_t features, unsigned version = 6,
                 bool has_data = false) {
  if (message.get_payload().length() != 0 || (!has_data && message.get_data().length() != 0))
    throw std::runtime_error("encoder input must have empty front and data");
  // Direct dispatch invokes the actual native feature-selected payload encoder;
  // Message::encode's decoded-payload reuse path is deliberately not involved.
  message.encode_payload(features);
  if (message.get_header().version != version)
    throw std::runtime_error("native encoder selected an unexpected message version");
  // Message::encode now only updates the native envelope and footer after
  // the direct fresh-object payload encode above. No decoded bytes are used.
  message.set_seq(1);  // Explicit offline transport input, not live session state.
  message.set_priority(CEPH_MSG_PRIO_DEFAULT);
  message.encode(features, MSG_CRC_ALL, true);
  project(root, name, message);
}

enum class Fields { extent, omap, xattr };

template<Fields fields>
inline void write_decoder_receipt(const std::filesystem::path& root,
                                  const std::string& name,
                                  const std::vector<OSDOp>& ops, bool reply) {
  std::ofstream out(root / (name + ".decoded-ops.json"));
  out.exceptions(std::ios::failbit | std::ios::badbit);
  out << "[";
  for (size_t i = 0; i != ops.size(); ++i) {
    const auto& op = ops[i];
    if (i) out << ",";
    const auto* packed = reinterpret_cast<const char*>(&op.op);
    out << "{\"code\":" << uint16_t(op.op.op)
        << ",\"flags\":" << uint32_t(op.op.flags);
    if constexpr (fields == Fields::xattr) {
      out << ",\"name_len\":" << uint32_t(op.op.xattr.name_len)
          << ",\"value_len\":" << uint32_t(op.op.xattr.value_len)
          << ",\"cmp_op\":" << unsigned(op.op.xattr.cmp_op)
          << ",\"cmp_mode\":" << unsigned(op.op.xattr.cmp_mode);
    } else {
      out << ",\"offset\":" << uint64_t(op.op.extent.offset)
          << (fields == Fields::omap ? ",\"input_len\":" : ",\"length\":")
          << uint64_t(op.op.extent.length);
    }
    out << ",\"payload_len\":" << uint32_t(op.op.payload_len)
        << ",\"union_hex\":\"" << hex(std::string(packed + 6, 28))
        << "\",\"indata_hex\":\"" << hex(op.indata.to_str())
        << "\",\"outdata_hex\":\"" << hex(op.outdata.to_str()) << "\"";
    if (reply) out << ",\"result\":" << int(op.rval);
    out << "}";
  }
  out << "]\n";
}

inline void write_snaps(std::ostream& out, const std::vector<snapid_t>& snaps) {
  out << "[";
  for (size_t i = 0; i != snaps.size(); ++i) {
    if (i) out << ",";
    out << uint64_t(snaps[i]);
  }
  out << "]";
}

// Each suite supplies its feature mask, envelope rules and operation fields.
// Snapshot and truncate cases also compare the message flags and versions.
struct OperationCodec {
  uint64_t features;
  void (*emit)(const std::filesystem::path&, const std::string&, Message&);
  void (*write_decoder_receipt)(const std::filesystem::path&, const std::string&,
                                const std::vector<OSDOp>&, bool);
  bool check_flags = false;

  ceph::ref_t<MOSDOp> decode_request(const std::filesystem::path& root, const std::string& name,
                                    const MOSDOp& source) const {
    auto decoded = ceph::make_message<MOSDOp>();
    decoded->set_header(source.get_header());
    ceph::buffer::list payload(source.get_payload());
    decoded->set_payload(payload);
    decoded->set_data(source.get_data());
    decoded->decode_payload();
    verify_operations(source.ops, decoded->ops, false);
    write_decoder_receipt(root, name, decoded->ops, false);
    return decoded;
  }

  template<class Vector, class Build>
  void emit_snapshot(const std::filesystem::path& root, const std::string& name,
                     const Vector& source, Build request) const {
    auto req = request(source);
    emit(root, name, *req);
    auto decoded = decode_request(root, name, *req);
    // The v6 decoder completes the final decode, so the snapshot fields are
    // directly comparable with the fresh encoder inputs.
    if (decoded->get_snapid() != source.snap ||
        decoded->get_snap_seq() != source.snap_seq ||
        decoded->get_snaps() != source.snaps ||
        decoded->get_flags() != req->get_flags() ||
        decoded->get_mtime() != source.mtime || decoded->get_tid() != 77)
      throw std::runtime_error("native request decoder changed snapshot fields");
    std::ofstream out(root / (name + ".decoded-message.json"));
    out.exceptions(std::ios::failbit | std::ios::badbit);
    out << "{\"flags\":" << decoded->get_flags()
        << ",\"snapid\":" << uint64_t(decoded->get_snapid())
        << ",\"snap_seq\":" << uint64_t(decoded->get_snap_seq())
        << ",\"snaps\":";
    write_snaps(out, decoded->get_snaps());
    out << ",\"mtime_seconds\":" << decoded->get_mtime().sec()
        << ",\"mtime_nanoseconds\":" << decoded->get_mtime().nsec()
        << ",\"map_epoch\":" << decoded->get_map_epoch()
        << ",\"tid\":" << decoded->get_tid()
        << ",\"object\":\"" << decoded->get_oid().name << "\"}\n";
    // This separately decoded object is never passed to an encoder.
  }

  void finish_reply(const std::filesystem::path& root, const std::string& name,
                    MOSDOpReply& response, int aggregate_result, int flags) const {
    emit(root, name, response);
    std::vector<OSDOp> encoded_ops;
    response.claim_ops(encoded_ops);  // Extract encoded ops; never re-encode.
    auto decoded = ceph::make_message<MOSDOpReply>();
    decoded->set_header(response.get_header());
    ceph::buffer::list payload(response.get_payload());
    decoded->set_payload(payload);
    decoded->set_data(response.get_data());
    decoded->decode_payload();
    if (decoded->get_result() != aggregate_result || decoded->get_tid() != 77 ||
        (check_flags && decoded->get_flags() != flags))
      throw std::runtime_error("native reply decoder changed result, flags or TID");
    std::vector<OSDOp> decoded_ops;
    decoded->claim_ops(decoded_ops);
    verify_operations(encoded_ops, decoded_ops, true);
    write_decoder_receipt(root, name, decoded_ops, true);
    if (!check_flags) return;
    std::ofstream out(root / (name + ".decoded-message.json"));
    out.exceptions(std::ios::failbit | std::ios::badbit);
    out << "{\"flags\":" << decoded->get_flags()
        << ",\"result\":" << decoded->get_result()
        << ",\"replay_epoch\":" << decoded->get_replay_version().epoch
        << ",\"replay_version\":" << decoded->get_replay_version().version
        << ",\"user_version\":" << decoded->get_user_version()
        << ",\"map_epoch\":" << decoded->get_map_epoch()
        << ",\"tid\":" << decoded->get_tid()
        << ",\"object\":\"" << decoded->get_oid().name << "\"}\n";
  }

  void reply(const std::filesystem::path& root, const std::string& name,
             ceph::ref_t<MOSDOp> req, std::vector<OSDOp> outputs,
             int aggregate_result, int acktype, eversion_t replay = eversion_t(11, 20),
             version_t user = 19) const {
    req->encode_payload(features);
    // Public constructor keeps request mode bits and replaces only completion
    // flags. RETURNVEC is set, so output data is not ignored.
    auto response = ceph::make_message<MOSDOpReply>(req.get(), aggregate_result, 11,
        acktype, false);
    response->set_reply_versions(replay, user);
    // Public claim_ops supplies the input union echoes, explicit outputs and
    // logical per-op results with input data cleared.
    for (auto& op : outputs) op.indata.clear();
    response->claim_ops(outputs);
    const int flags = (req->get_flags() & ~(CEPH_OSD_FLAG_ONDISK |
        CEPH_OSD_FLAG_ONNVRAM | CEPH_OSD_FLAG_ACK)) | acktype;
    finish_reply(root, name, *response, aggregate_result, flags);
  }

  void reply(const std::filesystem::path& root, const std::string& name,
             ceph::ref_t<MOSDOp> req, std::vector<OSDOp> outputs,
             int result) const {
    reply(root, name, std::move(req), std::move(outputs), result,
          result < 0 ? 0 : CEPH_OSD_FLAG_ACK);
  }
};
}  // namespace native_vector
