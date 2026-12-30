#!/usr/bin/env python3
"""Development-only native MClientCaps/MClientCapRelease/MClientLease/MClientSnap/
MClientQuota encoder/decoder builder for an owned disposable container. Unlike
the earlier MDS suites, MClientCaps carries its xattr blob in the middle
segment, so every vector records front, middle and data segments.

The native C++ wrapper includes unchanged LGPL-2.1 Ceph source headers from the
pinned commit; it does not copy the implementation. Generated Ceph configuration
must come from the official CMake build rather than invented ABI definitions.
This script performs no socket capture, interception, or product-module edits.
"""
from native_builder import COMMIT, RELEASE, IMAGE, command, build_sdk
import argparse
import hashlib
import json
import pathlib

# Message type, canonical header version, transaction ID and native decoder
# receipt key for each vector. MClientCaps declares 12/1 (kept only with FLOCK
# and EXPORT_PEER) and MClientCapRelease 2/1; MClientLease, MClientSnap and
# MClientQuota keep the Message default version 1, whose zero compat version
# Message::encode normalizes to 1. Only the client flush and its FLUSH_ACK
# carry a transaction (the client flush TID 77).
VECTORS = {
    "mds-caps-native-caps-grant": (0x310, 12, 0, "decoded_caps"),
    "mds-caps-native-caps-export": (0x310, 12, 0, "decoded_caps"),
    "mds-caps-native-caps-import": (0x310, 12, 0, "decoded_caps"),
    "mds-caps-native-caps-flush-ack": (0x310, 12, 77, "decoded_caps"),
    "mds-caps-native-caps-update": (0x310, 12, 77, "decoded_caps"),
    "mds-caps-native-cap-release": (0x313, 2, 0, "decoded_cap_release"),
    "mds-caps-native-lease-revoke": (0x311, 1, 0, "decoded_lease"),
    "mds-caps-native-lease-release": (0x311, 1, 0, "decoded_lease"),
    "mds-caps-native-snap-split": (0x312, 1, 0, "decoded_snap"),
    "mds-caps-native-quota": (0x314, 1, 0, "decoded_quota"),
}


def build(root, wrapper, build_target="mds_caps_native_encoder", output_name="encoded-mds-caps", status=None):
    built = build_sdk(root, wrapper, build_target, output_name, run=command)
    output = built.output
    command([str(built.binary), str(output)], root, "native-canonical-message-encoding", built.environment)
    fixtures = {}
    for front in sorted(output.glob("*.front.bin")):
        name = front.name[:-len(".front.bin")]
        middle = (output / (name + ".middle.bin")).read_bytes()
        data = (output / (name + ".data.bin")).read_bytes()
        header = (output / (name + ".header.bin")).read_bytes()
        metadata = json.loads((output / (name + ".native-header.json")).read_text())
        if name not in VECTORS:
            raise RuntimeError("native encoder emitted an unreviewed vector " + name)
        typ, version, tid, key = VECTORS[name]
        if typ == 0x310 and RELEASE["family"] == "umbrella":
            version = 13
        if typ == 0x310 and RELEASE["family"] == "quincy":
            version = 11
        # Only MClientCaps has a middle segment; data is always empty.
        if len(header) != 41 or metadata["type"] != typ or metadata["version"] != version or metadata["compat"] != 1 or metadata["tid"] != tid or metadata["front_len"] != front.stat().st_size or metadata["middle_len"] != len(middle) or (middle and typ != 0x310) or metadata["data_len"] != len(data) or data:
            raise RuntimeError("native header/envelope proof is incomplete for " + name)
        fixtures[name] = {"front_hex": front.read_bytes().hex(), "middle_hex": middle.hex(), "data_hex": data.hex(),
                          "front_bytes": front.stat().st_size, "middle_bytes": len(middle), "data_bytes": len(data),
                          "header_hex": header.hex(), "header_bytes": len(header),
                          "native_header": metadata,
                          key: json.loads((output / (name + ".decoded.json")).read_text())}
        receipt = fixtures[name][key]
        if receipt["message_type"] != typ or receipt["version"] != version or receipt["tid"] != tid:
            raise RuntimeError("native decoder receipt differs from its envelope for " + name)
        for segment, value in (("front", front.read_bytes()), ("middle", middle), ("data", data), ("header", header)):
            fixtures[name][segment + "_sha256"] = hashlib.sha256(value).hexdigest()
    if sorted(fixtures) != sorted(VECTORS):
        raise RuntimeError("native encoder did not emit exactly the ten capability vectors")
    result = {**built.receipt(wrapper, __file__),
              "native_payload_encoder_verified": True,
              "canonical_message_encode_verified": True,
              "native_message_header_verified": True,
              "native_payload_decoder_verified": True,
              "header_proof_scope": "native Message envelope settings and MessageFrame serialization of an explicit offline header2 projection; not ProtocolV2 live session execution",
              "offline_transport_inputs": {"sequence": 1, "flush_transaction": 77, "ack_sequence": 3, "priority": "CEPH_MSG_PRIO_DEFAULT", "message_crc_flags": "MSG_CRC_ALL",
                                           "message_features": "CEPH_FEATURE_FLOCK | CEPH_FEATURE_EXPORT_PEER | CEPH_FEATURE_MDS_INLINE_DATA"},
              "launcher_sha256": hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest(),
              "status": status or "ten freshly constructed native MClientCaps/MClientCapRelease/MClientLease/MClientSnap/MClientQuota messages canonically Message::encode encoded once and separately decoded with their middle segment; empty payloads required and decoded objects never re-encoded",
              "blob_proof_scope": "snap traces use native SnapRealmInfoNew encode/decode, xattr blobs the native map<string,bufferptr> encode/decode and the flock blob the native ceph_filelock encoder in the Client::_encode_filelocks layout; MClientCaps carries the flock blob opaquely",
              "fixtures": fixtures}
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
