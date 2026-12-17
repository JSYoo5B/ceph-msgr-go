#!/usr/bin/env python3
"""Independent development-only MPing native producer/decoder builder.

Adapted from this repository's MDS map builder without changing its provenance.
Uses unchanged pinned LGPL-2.1 Ceph headers/library and official CMake config.
The source-shaped request is fresh/empty; MON reply has native string payload
prefilled before canonical Message::encode. This distinction proves request
compat1 versus reply compat0; no header is forged to normalize the reply.
"""
from native_builder import COMMIT, IMAGE, command, build_sdk
import argparse
import hashlib
import json
import pathlib
import re


def build(root, wrapper, build_target="mon_ping_native_encoder", output_name="encoded-mon-ping", status=None):
    built = build_sdk(root, wrapper, build_target, output_name, jobs=4, run=command)
    output = built.output
    checkout = root / ("ceph-" + COMMIT)
    command([str(built.binary), str(output)], root, "native-canonical-message-encoding", built.environment)
    fixtures = {}
    expected = {
        "mon-ping-native-request": (False, 1),
        "mon-ping-native-reply-json": (True, 0),
        "mon-ping-native-reply-empty": (True, 0),
        "mon-ping-native-reply-binary": (True, 0),
    }
    for name, (reply, compat) in expected.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                 for part in ("front", "middle", "data", "header")}
        header = parts["header"]
        metadata = json.loads((output / (name + ".native-header.json")).read_text())
        receipt = json.loads((output / (name + ".decoded-ping.json")).read_text())
        if (len(header) != 41 or metadata["type"] != 2 or metadata["version"] != 1 or
                metadata["compat"] != compat or metadata["tid"] != 0 or
                metadata["seq"] != 1 or metadata["ack_seq"] != 3 or
                metadata["priority"] != 127 or metadata["data_off"] != 0 or
                metadata["reserved"] != 0 or metadata["flags"] != 1 or
                metadata["front_len"] != len(parts["front"]) or metadata["middle_len"] != 0 or
                metadata["data_len"] != 0 or parts["middle"] or parts["data"]):
            raise RuntimeError("native MPing source envelope differs for " + name)
        if (int.from_bytes(header[16:18], "little") != 2 or
                int.from_bytes(header[20:22], "little") != 1 or
                int.from_bytes(header[37:39], "little") != compat or
                int.from_bytes(header[8:16], "little") != 0):
            raise RuntimeError("native MPing header projection differs for " + name)
        if receipt["is_reply"] != reply or receipt["payload_prepopulated"] != reply:
            raise RuntimeError("native MPing producer receipt differs for " + name)
        raw = bytes.fromhex(receipt["raw_hex"])
        if receipt["payload_bytes"] != len(raw):
            raise RuntimeError("native MPing decoder receipt length differs")
        if reply:
            if len(parts["front"]) < 4 or int.from_bytes(parts["front"][:4], "little") != len(raw) or parts["front"][4:] != raw:
                raise RuntimeError("native Ceph string decoder receipt differs for " + name)
        elif parts["front"] or raw:
            raise RuntimeError("native request must remain empty")
        fixtures[name] = {"native_header": metadata, "decoded_ping": receipt}
        for part, value in parts.items():
            fixtures[name][part + "_hex"] = value.hex()
            fixtures[name][part + "_bytes"] = len(value)
            fixtures[name][part + "_sha256"] = hashlib.sha256(value).hexdigest()
    actual_names = {path.name[:-len(".front.bin")] for path in output.glob("*.front.bin")}
    if actual_names != set(expected):
        raise RuntimeError("native MPing vector set differs")
    result = {**built.receipt(wrapper, __file__),
              "build_architecture": built.machine,
              "native_payload_encoder_verified": True,
              "canonical_message_encode_verified": True,
              "native_message_header_verified": True,
              "native_payload_decoder_verified": True,
              "header_proof_scope": "native Message envelope settings and MessageFrame serialization of an explicit offline header2 projection; not ProtocolV2 live session execution",
              "offline_transport_inputs": {"sequence": 1, "ack_sequence": 3, "priority": "CEPH_MSG_PRIO_DEFAULT", "message_crc_flags": "MSG_CRC_ALL"},
              "launcher_sha256": hashlib.sha256(pathlib.Path(__file__).read_bytes()).hexdigest(),
              "producer_contract": "fresh empty request normalizes compat to 1; native string-prefilled MON reply retains compat 0",
              "source_files_sha256": {path: hashlib.sha256((checkout / path).read_bytes()).hexdigest() for path in
                  ("src/messages/MPing.h", "src/msg/Message.h", "src/msg/Message.cc", "src/mon/Monitor.cc", "src/mon/MonClient.h")},
              "status": status or "four fresh native MPing objects, source-shaped payload production then one canonical Message::encode, separate native MPing and Ceph string decoders; no decoded message re-encoded",
              "fixtures": fixtures}
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
