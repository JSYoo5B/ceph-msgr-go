#!/usr/bin/env python3
"""Closed native IgnoreCache MOSDOp oracle, using the shared native SDK builder.

Development only: official pinned LGPL-2.1 Ceph codecs, generated CMake config,
and matching ceph-common. Product builds/runtime do not import this script.
The 24 vectors are fresh native objects, never decoded messages re-encoded.
"""
import argparse
import hashlib
import json
import pathlib
import re
import struct

import native_builder as sdk

TARGET = "osd_ignore_cache_native_encoder"
KINDS = ("stat", "read", "writefull", "delete")
from native_features import CACHE_FEATURES as FEATURES
HEADER = struct.Struct("<QQHHHIHQBHH")
def collect(output):
    names = {f"ignore-cache-native-v{v}-{kind}-{mode}"
             for v in FEATURES for kind in KINDS for mode in ("normal", "ignore")}
    if {p.name[:-10] for p in output.glob("*.front.bin")} != names:
        raise RuntimeError("native vector set is not exactly 3 versions x 4 operations x 2 flags")
    fixtures = {}
    for version, features in FEATURES.items():
        for kind in KINDS:
            for ignore in (False, True):
                name = f"ignore-cache-native-v{version}-{kind}-{'ignore' if ignore else 'normal'}"
                parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                         for part in ("header", "front", "middle", "data")}
                h, front, data = parts["header"], parts["front"], parts["data"]
                if len(h) != HEADER.size or HEADER.unpack(h) != (1, 77, 42, 127, version, 0, 0, 3, 1, 3, 0) or parts["middle"]:
                    raise RuntimeError("native envelope differs: " + name)
                decoded = json.loads((output / (name + ".decoded.json")).read_text())
                mutation = kind in ("writefull", "delete")
                flags = 4 | 0x4000000 | (32 if mutation else 16) | (0x8000 if ignore else 0)
                expected = dict(features=features, flags=flags, pool=7,
                                seed=0x11223344 if version == 6 else 0x44, shard=-1,
                                raw_hash=0x11223344, client_inc=1, reqid_inc=1, reqid_tid=77,
                                epoch=11, locator_hash=-1, object="cache-codec", key="route-key",
                                namespace="tenant", snap=(1 << 64)-2, snap_seq=0, snaps=[], retry_attempt=0,
                                mtime_seconds=1700000000 if mutation else 0, mtime_nanoseconds=5 if mutation else 0,
                                otel_valid=False, finish_decode_performed=version >= 8, second_finish_decode_needed=False)
                for field, value in expected.items():
                    if decoded.get(field) != value or type(decoded.get(field)) is not type(value):
                        raise RuntimeError("native decoder identity/flags differ: " + name + ":" + field)
                offset = 8 if version == 6 else 32
                if int.from_bytes(front[offset:offset+4], "little") != flags:
                    raise RuntimeError("native flags disagree with decoder")
                if version >= 8 and (front[63:87] != bytes(24) or int.from_bytes(front[-8:], "little") != features):
                    raise RuntimeError("native trace/features differ")
                if version == 9 and front[87:94] != bytes.fromhex("01010100000000"):
                    raise RuntimeError("native v9 trace is not the invalid empty envelope")
                op = decoded.get("operation", {})
                code = {"stat": 0x1202, "read": 0x1201, "writefull": 0x2202, "delete": 0x2205}[kind]
                payload = b"\x00\xffA\n" if kind == "writefull" else b""
                extent = ((2, 4) if kind == "read" else (0, 4) if kind == "writefull" else (0, 0))
                union = struct.pack("<QQ", *extent) + bytes(12)
                if op != dict(code=code, flags=0, offset=extent[0], length=extent[1], payload_len=len(payload),
                              union_hex=union.hex(), indata_hex=payload.hex()) or data != payload:
                    raise RuntimeError("native packed standalone operation differs: " + name)
                fixture = dict(version=version, kind=kind, ignore_cache=ignore, decoded=decoded)
                for part, raw in parts.items():
                    fixture[part + "_hex"] = raw.hex()
                    fixture[part + "_sha256"] = hashlib.sha256(raw).hexdigest()
                fixtures[name] = fixture
            normal = bytes.fromhex(fixtures[f"ignore-cache-native-v{version}-{kind}-normal"]["front_hex"])
            ignored = bytearray(bytes.fromhex(fixtures[f"ignore-cache-native-v{version}-{kind}-ignore"]["front_hex"]))
            ignored[offset:offset+4] = normal[offset:offset+4]
            if normal != ignored:
                raise RuntimeError("normal/IgnoreCache differ beyond the request flag")
    return fixtures


def build(root, wrapper):
    result, output = sdk.build_role(root, wrapper, __file__, TARGET, "encoded-ignore-cache", audit=sdk.original_sources)
    result.update(fixtures=collect(output),
                  producer_contract="24 fresh canonical MOSDOp objects: v6/v8/v9, standalone STAT/READ/WRITEFULL/DELETE, head replicated NO_SHARD, identical bit35 features with only IgnoreCache request flag changed",
                  status="native canonical encoder and separate fresh decoder verified; offline envelope projection, not live ProtocolV2 execution")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
