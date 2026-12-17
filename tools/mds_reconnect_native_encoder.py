#!/usr/bin/env python3
"""Development-only native MClientReconnect encoder/decoder builder for an owned
disposable container. Unlike the earlier MDS suites, MClientReconnect carries
its whole payload in the data segment, so every vector requires an empty front
and middle and records the data segment.

The native C++ wrapper includes unchanged LGPL-2.1 Ceph source headers from the
pinned commit; it does not copy the implementation. Generated Ceph configuration
must come from the official CMake build rather than invented ABI definitions.
This script performs no socket capture, interception, or product-module edits.
"""
from native_builder import COMMIT, IMAGE, command, build_sdk
import argparse
import hashlib
import json
import pathlib

# Cap count, realm count and "more" flag of each vector. Every vector is
# MClientReconnect type 23 at its declared HEAD_VERSION 5/COMPAT_VERSION 4
# (set_encoding_version(0) is never called), carries no transaction ID and
# keeps its whole payload in the data segment.
RECONNECT_TYPE, RECONNECT_VERSION, RECONNECT_COMPAT = 23, 5, 4
VECTORS = {
    "mds-reconnect-native-reconnect-two-caps": (2, 2, False),
    "mds-reconnect-native-reconnect-more": (1, 0, True),
    "mds-reconnect-native-reconnect-empty": (0, 1, False),
}


def build(root, wrapper, build_target="mds_reconnect_native_encoder", output_name="encoded-mds-reconnect", status=None):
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
        caps, realms, more = VECTORS[name]
        # The payload is entirely in the data segment: front and middle empty.
        if len(header) != 41 or metadata["type"] != RECONNECT_TYPE or metadata["version"] != RECONNECT_VERSION or metadata["compat"] != RECONNECT_COMPAT or metadata["tid"] != 0 or metadata["front_len"] != 0 or front.stat().st_size or metadata["middle_len"] != 0 or middle or metadata["data_len"] != len(data) or not data:
            raise RuntimeError("native header/envelope proof is incomplete for " + name)
        fixtures[name] = {"front_hex": front.read_bytes().hex(), "data_hex": data.hex(),
                          "front_bytes": front.stat().st_size, "data_bytes": len(data),
                          "header_hex": header.hex(), "header_bytes": len(header),
                          "native_header": metadata,
                          "decoded_reconnect": json.loads((output / (name + ".decoded.json")).read_text())}
        receipt = fixtures[name]["decoded_reconnect"]
        if receipt["message_type"] != RECONNECT_TYPE or receipt["version"] != RECONNECT_VERSION or receipt["compat_version"] != RECONNECT_COMPAT or receipt["tid"] != 0 or len(receipt["caps"]) != caps or len(receipt["realms"]) != realms or receipt["more"] is not more:
            raise RuntimeError("native decoder receipt differs from its envelope for " + name)
        for segment, value in (("front", front.read_bytes()), ("data", data), ("header", header)):
            fixtures[name][segment + "_sha256"] = hashlib.sha256(value).hexdigest()
    if sorted(fixtures) != sorted(VECTORS):
        raise RuntimeError("native encoder did not emit exactly the three reconnect vectors")
    result = {**built.receipt(wrapper, __file__),
              "native_payload_encoder_verified": True,
              "canonical_message_encode_verified": True,
              "native_message_header_verified": True,
              "native_payload_decoder_verified": True,
              "header_proof_scope": "native Message envelope settings and MessageFrame serialization of an explicit offline header2 projection; not ProtocolV2 live session execution",
              "offline_transport_inputs": {"sequence": 1, "ack_sequence": 3, "priority": "CEPH_MSG_PRIO_DEFAULT", "message_crc_flags": "MSG_CRC_ALL",
                                           "message_features": "CEPH_FEATURE_FLOCK | CEPH_FEATURE_MDSENC (ignored at the default header version 5)"},
              "launcher_sha256": hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest(),
              "status": status or "three freshly constructed native MClientReconnect v5/compat4 messages filled with add_cap/add_snaprealm/mark_more, canonically Message::encode encoded once and separately decoded from their data segment; empty front and middle required and decoded objects never re-encoded",
              "blob_proof_scope": "the flock blob uses the native ceph_filelock encoder in the Client::_encode_filelocks layout and is decoded natively in the Server::recover_filelocks layout; MClientReconnect carries it opaquely",
              "fixtures": fixtures}
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
