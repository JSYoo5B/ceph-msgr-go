#!/usr/bin/env python3
"""Closed CHECKSUM compound request oracle using the shared native SDK.

Development only: pinned LGPL-2.1 Ceph codecs and official generated config.
This produces request wire evidence, not checksum values or server execution.

"""
import argparse
import hashlib
import json
import pathlib
import struct

import native_builder as sdk

TARGET = "osd_checksum_compound_native_encoder"
from native_features import FEATURES
HEADER = struct.Struct("<QQHHHIHQBHH")
SHAPES = ("mixed", "compare-boundary", "eof-layout", "assert-boundary", "checksum-boundary")


def operation(code, union, data=b""):
    if len(union) != 28:
        raise RuntimeError("oracle union must have the native packed width")
    offset, length = struct.unpack_from("<QQ", union)
    return dict(code=code, flags=0, offset=offset, length=length, payload_len=len(data),
                union_hex=union.hex(), indata_hex=data.hex(), outdata_hex="", result=0)


def checksum(kind, offset, length, chunk, seed):
    return operation(0x121f, struct.pack("<QQIB7x", offset, length, chunk, kind),
                     seed.to_bytes(8 if kind == 1 else 4, "little"))


def read(offset, length):
    return operation(0x1201, struct.pack("<QQ12x", offset, length))


def stat():
    return operation(0x1202, bytes(28))


def expected_operations(shape):
    if shape == "mixed":
        return [checksum(2, 0, 8, 4, 0x1234), stat(), read(4, 8),
                checksum(1, 0, 16, 0, 0xfedcba9876543210)]
    if shape == "compare-boundary":
        return [checksum(0, 0, 8, 0, 0xffffffff),
                operation(0x1220, struct.pack("<QQ12x", 0, 4), bytes.fromhex("00ff410a")),
                checksum(1, 8, 8, 4, 0x8000000000000001), stat()]
    if shape == "eof-layout":
        return [checksum(2, 16, 8, 4, 1), read(0, 8), stat()]
    if shape == "assert-boundary":
        return [checksum(2, 0, 8, 4, 1), operation(0x1208, struct.pack("<8xQ12x", 9)),
                checksum(1, 0, 8, 0, 2), read(0, 4)]
    if shape == "checksum-boundary":
        return [read(0, 4), checksum(2, 12, 8, 8, 3), stat(), checksum(0, 0, 8, 0, 4)]
    raise RuntimeError("unknown closed compound shape")


def exact(got, want):
    # bool is an int subclass: preserve JSON type as part of the proof contract.
    if type(got) is not type(want):
        return False
    if isinstance(want, dict):
        return got.keys() == want.keys() and all(exact(got[k], v) for k, v in want.items())
    if isinstance(want, list):
        return len(got) == len(want) and all(exact(a, b) for a, b in zip(got, want))
    return got == want


def collect(output):
    names = {f"checksum-compound-native-v{v}-{shape}" for v in FEATURES for shape in SHAPES}
    expected_files = {name + suffix for name in names
                      for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin", ".decoded.json")}
    if {p.name for p in output.iterdir()} != expected_files:
        raise RuntimeError("native output must be exactly 15 requests x 5 files; no replies")
    fixtures = {}
    for version, features in FEATURES.items():
        if features & (1 << 35):
            raise RuntimeError("unrelated cache-pool capability must remain absent")
        for shape in SHAPES:
            name = f"checksum-compound-native-v{version}-{shape}"
            for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin", ".decoded.json"):
                path = output / (name + suffix)
                if not path.is_file() or path.stat().st_size > 16384:
                    raise RuntimeError("native evidence segment is missing or unbounded: " + name)
            parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                     for part in ("header", "front", "middle", "data")}
            h, front, data = parts["header"], parts["front"], parts["data"]
            if len(h) != HEADER.size or HEADER.unpack(h) != (1, 77, 42, 127, version, 0, 0, 3, 1, 3, 0) or parts["middle"]:
                raise RuntimeError("native canonical request envelope differs: " + name)
            operations = expected_operations(shape)
            decoded = json.loads((output / (name + ".decoded.json")).read_text())
            flags = 4 | 0x4000000 | 16
            expected = dict(features=features, flags=flags, pool=7,
                            seed=0x11223344 if version == 6 else 0x44, shard=-1,
                            raw_hash=0x11223344, client_inc=1, reqid_inc=1, reqid_tid=77,
                            epoch=11, locator_hash=-1, object="checksum-compound-codec", key="route-key",
                            namespace="tenant", snap=(1 << 64)-2, snap_seq=0, snaps=[], retry_attempt=0,
                            mtime_seconds=0, mtime_nanoseconds=0, otel_valid=False,
                            finish_decode_performed=version >= 8, second_finish_decode_needed=False,
                            operations=operations)
            if not exact(decoded, expected):
                raise RuntimeError("fresh native decoded compound identity/operations differ: " + name)
            offset = 8 if version == 6 else 32
            if int.from_bytes(front[offset:offset+4], "little") != flags:
                raise RuntimeError("native front flags disagree with decoder")
            if version >= 8 and (front[63:87] != bytes(24) or int.from_bytes(front[-8:], "little") != features):
                raise RuntimeError("native trace/features differ")
            if version == 9 and front[87:94] != bytes.fromhex("01010100000000"):
                raise RuntimeError("native v9 trace must have the invalid empty envelope")
            packed_ops = len(operations).to_bytes(2, "little") + b"".join(
                struct.pack("<HI", op["code"], op["flags"]) + bytes.fromhex(op["union_hex"]) +
                struct.pack("<I", op["payload_len"]) for op in operations)
            if front.count(packed_ops) != 1:
                raise RuntimeError("native wire op count/order/packed union differs: " + name)
            if data != b"".join(bytes.fromhex(op["indata_hex"]) for op in operations):
                raise RuntimeError("native compound seeds/CMPEXT input concatenation differs: " + name)
            fixture = dict(version=version, shape=shape, decoded=decoded)
            for part, raw in parts.items():
                fixture[part + "_hex"] = raw.hex()
                fixture[part + "_sha256"] = hashlib.sha256(raw).hexdigest()
            fixtures[name] = fixture
    return fixtures


def build(root, wrapper):
    result, output = sdk.build_role(root, wrapper, __file__, TARGET, "encoded-checksum-compound", audit=sdk.original_sources)
    result.update(fixtures=collect(output),
                  producer_contract="15 fresh canonical MOSDOp requests: v6/v8/v9 x 5 fixed CHECKSUM/READ/STAT/ASSERT_VER/CMPEXT compound layouts, head replicated NO_SHARD, default features, no constructed replies or server execution claim",
                  status="native canonical encoder and separate fresh decoder verified; offline envelope projection, not live ProtocolV2 execution")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
