#!/usr/bin/env python3
"""Development-only current MGR service vectors; no product dependency.

Use the shared builder for the pinned Ceph CMake configuration.
Then compile a separate wrapper against that matching native library.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest

HEADER = struct.Struct("<QQHHHIHQBHH")
SHAPES = {"open-empty": (0x700, 3), "open-populated": (0x700, 3),
          "update": (0x70b, 2), "report-omitted": (0x702, 9),
          "report-empty": (0x702, 9), "report-populated": (0x702, 9),
          "configure": (0x701, 4), "close": (0x708, 1)}


def hex_map(values):
    return {key.encode().hex(): value.hex() for key, value in values.items()}


def expected_fields(name):
    identity = dict(service_hex=b"svc".hex(), daemon_hex=b"d1".hex())
    binary = b"\0\xff"
    if name.startswith("open-"):
        populated = name == "open-populated"
        return dict(identity, service_daemon=True, config_bytes=0, defaults_bytes=0,
                    metadata_hex=hex_map({"b": b"2", "a": b"1", "binary": binary}) if populated else {},
                    status_hex=hex_map({"state": b"up"}) if populated else {})
    if name == "update":
        return dict(identity, need_metadata_update=True,
                    metadata_hex=hex_map({"zone": b"b", "binary": binary}), status_hex={})
    if name.startswith("report-"):
        status = task = None
        if name == "report-empty":
            status, task = {}, {}
        elif name == "report-populated":
            status, task = hex_map({"state": b"busy", "binary": binary}), hex_map({"task": b"x"})
        return dict(identity, status_hex=status, task_hex=task,
                    packed_hex="010100000000", empty_auxiliary_fields=True)
    if name == "configure":
        return dict(period=5, threshold=2, empty_extensions=True)
    if name == "close":
        return identity
    raise RuntimeError("unknown native service vector")


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in
                (".front.bin", ".middle.bin", ".data.bin", ".header.bin", ".decoded.json")}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native service artifact set differs")
    fixtures = {}
    for name, (typ, version) in SHAPES.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                 for part in ("front", "middle", "data", "header")}
        if (len(parts["header"]) != HEADER.size or
                HEADER.unpack(parts["header"]) != (1, 0, typ, 127, version, 0, 0, 3, 1, 1, 0) or
                parts["middle"] or parts["data"] or not parts["front"]):
            raise RuntimeError("native service envelope differs: " + name)
        fields = json.loads((output / (name + ".decoded.json")).read_bytes())
        # JSON booleans and integers are distinct receipts, despite Python's
        # True == 1. Canonical JSON comparison preserves that distinction.
        if json.dumps(fields, sort_keys=True) != json.dumps(expected_fields(name), sort_keys=True):
            raise RuntimeError("native service decoder fields differ: " + name)
        fixtures[name] = dict(type=typ, version=version, compat=1, decoded=fields)
        for part, raw in parts.items():
            fixtures[name][part + "_hex"] = raw.hex()
            fixtures[name][part + "_sha256"] = hashlib.sha256(raw).hexdigest()
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "mgr_service_native_encoder", "encoded-mgr-service")
    checkout = root / ("ceph-" + COMMIT)
    result.update(source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/messages/MMgrOpen.h", "src/messages/MMgrUpdate.h",
                                        "src/messages/MMgrReport.h", "src/messages/MMgrConfigure.h",
                                        "src/messages/MMgrClose.h", "src/mgr/MgrClient.cc",
                                        "src/mgr/DaemonServer.cc", "src/msg/Message.cc",
                                        "src/msg/async/frames_v2.h")},
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
