#!/usr/bin/env python3
"""Development-only native MClientSession encoder/decoder builder for an owned disposable container.

The native C++ wrapper includes unchanged LGPL-2.1 Ceph source headers from the
pinned commit; it does not copy the implementation. Generated Ceph configuration
must come from the official CMake build rather than invented ABI definitions.
This script performs no socket capture, interception, or product-module edits.
"""
from native_builder import COMMIT, IMAGE, RELEASE, command, build_sdk
import argparse
import hashlib
import json
import pathlib

# MClientSession header version selected by the native encoder for each
# vector: 7 (5 on Quincy) when metadata or supported features are present,
# otherwise 1.
VERSIONS = {
    "mds-session-native-request-open": 7,
    "mds-session-native-request-renewcaps": 1,
    "mds-session-native-request-close": 1,
    "mds-session-native-open": 7,
    "mds-session-native-reject": 7,
    "mds-session-native-renewcaps": 1,
    "mds-session-native-recall-state": 1,
    "mds-session-native-stale": 1,
}
if RELEASE["family"] == "quincy":
    VERSIONS = {name: 5 if version == 7 else version for name, version in VERSIONS.items()}


def build(root, wrapper, build_target="mds_session_native_encoder", output_name="encoded-mds-session", status=None):
    built = build_sdk(root, wrapper, build_target, output_name, run=command)
    output = built.output
    command([str(built.binary), str(output)], root, "native-canonical-message-encoding", built.environment)
    fixtures = {}
    for front in sorted(output.glob("*.front.bin")):
        name = front.name[:-len(".front.bin")]
        data = (output / (name + ".data.bin")).read_bytes()
        header = (output / (name + ".header.bin")).read_bytes()
        metadata = json.loads((output / (name + ".native-header.json")).read_text())
        if len(header) != 41 or name not in VERSIONS or metadata["type"] != 22 or metadata["version"] != VERSIONS[name] or metadata["compat"] != 1 or metadata["front_len"] != front.stat().st_size or metadata["middle_len"] != 0 or metadata["data_len"] != len(data):
            raise RuntimeError("native header/envelope proof is incomplete for " + name)
        fixtures[name] = {"front_hex": front.read_bytes().hex(), "data_hex": data.hex(),
                          "front_bytes": front.stat().st_size, "data_bytes": len(data),
                          "header_hex": header.hex(), "header_bytes": len(header),
                          "native_header": metadata,
                          "decoded_session": json.loads((output / (name + ".decoded-session.json")).read_text())}
        receipt = fixtures[name]["decoded_session"]
        if receipt["message_type"] != 22 or receipt["version"] != VERSIONS[name]:
            raise RuntimeError("native session decoder receipt differs from its envelope for " + name)
        for segment, value in (("front", front.read_bytes()), ("data", data), ("header", header)):
            fixtures[name][segment + "_sha256"] = hashlib.sha256(value).hexdigest()
    if sorted(fixtures) != sorted(VERSIONS):
        raise RuntimeError("native encoder did not emit exactly the eight session vectors")
    result = {**built.receipt(wrapper, __file__),
              "native_payload_encoder_verified": True,
              "canonical_message_encode_verified": True,
              "native_message_header_verified": True,
              "native_payload_decoder_verified": True,
              "header_proof_scope": "native Message envelope settings and MessageFrame serialization of an explicit offline header2 projection; not ProtocolV2 live session execution",
              "offline_transport_inputs": {"sequence": 1, "ack_sequence": 3, "priority": "CEPH_MSG_PRIO_DEFAULT", "message_crc_flags": "MSG_CRC_ALL"},
              "launcher_sha256": hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest(),
              "status": status or "eight freshly constructed native MClientSession messages canonically Message::encode encoded once and separately decoded; empty payloads required and decoded objects never re-encoded",
              "fixtures": fixtures}
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
