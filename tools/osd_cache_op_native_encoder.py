#!/usr/bin/env python3
"""Closed cache-tier operation request oracle using the shared native SDK.

Development only: pinned LGPL-2.1 Ceph codecs and official generated config.
This produces request wire evidence for CACHE_FLUSH, CACHE_TRY_FLUSH,
CACHE_EVICT, CACHE_PIN and CACHE_UNPIN, not tier state, dirty or pin flags,
lock modes or server execution.
"""
import argparse
import hashlib
import json
import pathlib
import struct

import native_builder as sdk

TARGET = "osd_cache_op_native_encoder"
# Default features plus the OSD_CACHEPOOL capability (bit 35) that a client
# sending cache operations negotiates; MOSDOp encodes features in the front.
from native_features import CACHE_FEATURES as FEATURES
HEADER = struct.Struct("<QQHHHIHQBHH")
SHAPES = ("flush", "try-flush", "evict", "pin", "pin-ignore-cache", "unpin", "unpin-ignore-cache")
ONDISK, WRITE, READ, RETURNVEC = 0x4, 0x20, 0x10, 0x4000000
IGNORE_CACHE, SKIPRWLOCKS, IGNORE_OVERLAY = 0x8000, 0x10000, 0x20000
# Independent model of each closed shape: opcode, request flags beyond
# ONDISK|RETURNVEC, and whether it is a mutation carrying an explicit mtime.
MODEL = {
    "flush": (0x821f, READ | IGNORE_CACHE | IGNORE_OVERLAY, False),
    "try-flush": (0x8221, READ | IGNORE_CACHE | IGNORE_OVERLAY | SKIPRWLOCKS, False),
    "evict": (0x8220, READ | IGNORE_CACHE | IGNORE_OVERLAY | SKIPRWLOCKS, False),
    "pin": (0x2224, WRITE, True),
    "pin-ignore-cache": (0x2224, WRITE | IGNORE_CACHE, True),
    "unpin": (0x2225, WRITE, True),
    "unpin-ignore-cache": (0x2225, WRITE | IGNORE_CACHE, True),
}
MTIME = (1700000000, 123456789)


def expected_operations(shape):
    code = MODEL[shape][0]
    return [dict(code=code, flags=0, offset=0, length=0, payload_len=0,
                 union_hex=bytes(28).hex(), indata_hex="", outdata_hex="", result=0)]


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
    names = {f"cache-op-native-v{v}-{shape}" for v in FEATURES for shape in SHAPES}
    expected_files = {name + suffix for name in names
                      for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin", ".decoded.json")}
    if {p.name for p in output.iterdir()} != expected_files:
        raise RuntimeError("native output must be exactly 21 requests x 5 files; no replies")
    fixtures = {}
    for version, features in FEATURES.items():
        if not features & (1 << 35):
            raise RuntimeError("cache operations require the negotiated cache-pool capability")
        for shape in SHAPES:
            name = f"cache-op-native-v{version}-{shape}"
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
            code, extra, write = MODEL[shape]
            flags = ONDISK | RETURNVEC | extra
            mtime = MTIME if write else (0, 0)
            expected = dict(features=features, flags=flags, pool=7,
                            seed=0x11223344 if version == 6 else 0x44, shard=-1,
                            raw_hash=0x11223344, client_inc=1, reqid_inc=1, reqid_tid=77,
                            epoch=11, locator_hash=-1, object="cache-op-codec", key="route-key",
                            namespace="tenant", snap=(1 << 64)-2, snap_seq=0, snaps=[], retry_attempt=0,
                            mtime_seconds=mtime[0], mtime_nanoseconds=mtime[1], otel_valid=False,
                            finish_decode_performed=version >= 8, second_finish_decode_needed=False,
                            operations=operations)
            if not exact(decoded, expected):
                raise RuntimeError("fresh native decoded cache-operation identity/operations differ: " + name)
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
            if data:
                raise RuntimeError("native cache operation must carry no input bytes: " + name)
            fixture = dict(version=version, shape=shape, decoded=decoded)
            for part, raw in parts.items():
                fixture[part + "_hex"] = raw.hex()
                fixture[part + "_sha256"] = hashlib.sha256(raw).hexdigest()
            fixtures[name] = fixture
    return fixtures


def build(root, wrapper):
    result, output = sdk.build_role(root, wrapper, __file__, TARGET, "encoded-cache-op", audit=sdk.original_sources)
    result.update(fixtures=collect(output),
                  producer_contract="21 fresh canonical MOSDOp requests: v6/v8/v9 x 7 closed single cache-tier operations (flush, try-flush, evict, pin and unpin with and without IGNORE_CACHE) with native-caller request flags, head replicated NO_SHARD, default features, no constructed replies or server execution claim",
                  status="native canonical encoder and separate fresh decoder verified; offline envelope projection, not live ProtocolV2 execution")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
