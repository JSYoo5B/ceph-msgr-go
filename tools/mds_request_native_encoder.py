#!/usr/bin/env python3
"""Development-only native MClientRequest/MClientRequestForward/MClientReply
encoder/decoder builder for an owned disposable container. Reply trace and
readdir bytes are an independent restatement of the MDS REPLY_ENCODING field
order validated only by the unchanged native client decoders; see the wrapper.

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

# Message type, canonical header version and native decoder receipt key for
# each vector. MClientRequest declares 6/1 (5/1 on Quincy); MClientReply and
# MClientRequestForward keep the Message default version 1, whose zero compat
# version Message::encode normalizes to 1.
VECTORS = {
    "mds-request-native-request-lookup": (24, 6, "decoded_request"),
    "mds-request-native-request-mkdir-release": (24, 6, "decoded_request"),
    "mds-request-native-request-rename": (24, 6, "decoded_request"),
    "mds-request-native-request-async-create": (24, 6, "decoded_request"),
    "mds-request-native-forward": (25, 1, "decoded_forward"),
    "mds-request-native-reply-lookup": (26, 1, "decoded_reply"),
    "mds-request-native-reply-readdir": (26, 1, "decoded_reply"),
    "mds-request-native-reply-unsafe-error": (26, 1, "decoded_reply"),
}
if RELEASE["family"] == "quincy":
    VECTORS = {name: (typ, 5 if typ == 24 else version, key) for name, (typ, version, key) in VECTORS.items()}


def build(root, wrapper, build_target="mds_request_native_encoder", output_name="encoded-mds-request", status=None):
    built = build_sdk(root, wrapper, build_target, output_name, run=command)
    output = built.output
    command([str(built.binary), str(output)], root, "native-canonical-message-encoding", built.environment)
    fixtures = {}
    for front in sorted(output.glob("*.front.bin")):
        name = front.name[:-len(".front.bin")]
        data = (output / (name + ".data.bin")).read_bytes()
        header = (output / (name + ".header.bin")).read_bytes()
        metadata = json.loads((output / (name + ".native-header.json")).read_text())
        if name not in VECTORS:
            raise RuntimeError("native encoder emitted an unreviewed vector " + name)
        typ, version, key = VECTORS[name]
        if len(header) != 41 or metadata["type"] != typ or metadata["version"] != version or metadata["compat"] != 1 or metadata["tid"] != 41 or metadata["front_len"] != front.stat().st_size or metadata["middle_len"] != 0 or metadata["data_len"] != len(data):
            raise RuntimeError("native header/envelope proof is incomplete for " + name)
        fixtures[name] = {"front_hex": front.read_bytes().hex(), "data_hex": data.hex(),
                          "front_bytes": front.stat().st_size, "data_bytes": len(data),
                          "header_hex": header.hex(), "header_bytes": len(header),
                          "native_header": metadata,
                          key: json.loads((output / (name + ".decoded.json")).read_text())}
        receipt = fixtures[name][key]
        if receipt["message_type"] != typ or receipt["version"] != version or receipt["tid"] != 41:
            raise RuntimeError("native decoder receipt differs from its envelope for " + name)
        for segment, value in (("front", front.read_bytes()), ("data", data), ("header", header)):
            fixtures[name][segment + "_sha256"] = hashlib.sha256(value).hexdigest()
    if sorted(fixtures) != sorted(VECTORS):
        raise RuntimeError("native encoder did not emit exactly the eight request/reply vectors")
    result = {**built.receipt(wrapper, __file__),
              "native_payload_encoder_verified": True,
              "canonical_message_encode_verified": True,
              "native_message_header_verified": True,
              "native_payload_decoder_verified": True,
              "header_proof_scope": "native Message envelope settings and MessageFrame serialization of an explicit offline header2 projection; not ProtocolV2 live session execution",
              "offline_transport_inputs": {"sequence": 1, "transaction": 41, "ack_sequence": 3, "priority": "CEPH_MSG_PRIO_DEFAULT", "message_crc_flags": "MSG_CRC_ALL"},
              "launcher_sha256": hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest(),
              "status": status or "eight freshly constructed native MClientRequest/MClientRequestForward/MClientReply messages canonically Message::encode encoded once and separately decoded; empty payloads required and decoded objects never re-encoded",
              "trace_proof_scope": "reply trace, readdir and InodeStat bytes restate the MDS REPLY_ENCODING field order (CInode::encode_inodestat, CDir::encode_dirstat, Locker::encode_lease need a live MDS) from native element encoders; they are proven only by complete consumption in the unchanged native client decoders, whose decoded fields form the receipts; snap traces use native SnapRealmInfoNew encode/decode",
              "fixtures": fixtures}
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
