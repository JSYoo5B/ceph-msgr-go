#!/usr/bin/env python3
"""Closed replica-read SPARSE_READ/READ compound request oracle using the shared native SDK.

Development only: pinned LGPL-2.1 Ceph codecs and official generated config.
This produces request wire evidence for the compound with BALANCE_READS or
LOCALIZE_READS at the head and at a read snapshot, not replica selection,
-EAGAIN bounces, allocation maps, object bytes or server execution. The head
and snapshot compound producers and the other producers, drivers and proofs
are unchanged.
"""
import argparse
import hashlib
import json
import pathlib
import struct

import native_builder as sdk

TARGET = "osd_sparse_read_compound_replica_native_encoder"
from native_features import FEATURES
HEADER = struct.Struct("<QQHHHIHQBHH")
SHAPES = ("head-balance", "head-localize", "snap-balance", "snap-localize")
MAXSNAP, NOSNAP = (1 << 64) - 3, (1 << 64) - 2
BALANCE_READS, LOCALIZE_READS = 0x100, 0x2000
# Each closed request: its op layout (the head producer's layout of that name),
# the snap id it reads at and its one replica-read request flag.
LAYOUTS = {"head-balance": ("librbd-mixed", NOSNAP, BALANCE_READS),
           "head-localize": ("fadvise-each", NOSNAP, LOCALIZE_READS),
           "snap-balance": ("fadvise-each", 5, BALANCE_READS),
           "snap-localize": ("librbd-mixed", MAXSNAP, LOCALIZE_READS)}
RANDOM, SEQUENTIAL, WILLNEED, DONTNEED, NOCACHE = 0x4, 0x8, 0x10, 0x20, 0x40


def operation(code, offset, length, flags=0):
    union = struct.pack("<QQ12x", offset, length)
    return dict(code=code, flags=flags, offset=offset, length=length, payload_len=0,
                union_hex=union.hex(), indata_hex="", outdata_hex="", result=0)


def sparse(offset, length, flags=0):
    return operation(0x1205, offset, length, flags)


def read(offset, length, flags=0):
    return operation(0x1201, offset, length, flags)


def expected_operations(shape):
    layout = LAYOUTS[shape][0]
    if layout == "librbd-mixed":
        return [sparse(0, 0x10000), read(0x10000, 0x1000), sparse(0x11000, 0x20000, SEQUENTIAL)]
    if layout == "fadvise-each":
        return [sparse(0, 4096, RANDOM), read(4096, 4096, NOCACHE),
                sparse(8192, 4096, DONTNEED), read(12288, 16, WILLNEED)]
    raise RuntimeError("unknown closed replica compound layout")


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
    names = {f"sparse-read-compound-replica-native-v{v}-{shape}" for v in FEATURES for shape in SHAPES}
    expected_files = {name + suffix for name in names
                      for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin", ".decoded.json")}
    if {p.name for p in output.iterdir()} != expected_files:
        raise RuntimeError("native output must be exactly 12 requests x 5 files; no replies")
    fixtures = {}
    for version, features in FEATURES.items():
        if features & (1 << 35):
            raise RuntimeError("unrelated cache-pool capability must remain absent")
        for shape in SHAPES:
            name = f"sparse-read-compound-replica-native-v{version}-{shape}"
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
            flags = 4 | 0x4000000 | 16 | LAYOUTS[shape][2]
            expected = dict(features=features, flags=flags, pool=7,
                            seed=0x11223344 if version == 6 else 0x44, shard=-1,
                            raw_hash=0x11223344, client_inc=1, reqid_inc=1, reqid_tid=77,
                            epoch=11, locator_hash=-1, object="sparse-read-compound-replica-codec", key="route-key",
                            namespace="tenant", snap=LAYOUTS[shape][1], snap_seq=0, snaps=[], retry_attempt=0,
                            mtime_seconds=0, mtime_nanoseconds=0, otel_valid=False,
                            finish_decode_performed=version >= 8, second_finish_decode_needed=False,
                            operations=operations)
            if not exact(decoded, expected):
                raise RuntimeError("fresh native decoded replica compound identity/operations differ: " + name)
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
                raise RuntimeError("native SPARSE_READ/READ compound must carry no input bytes: " + name)
            fixture = dict(version=version, shape=shape, decoded=decoded)
            for part, raw in parts.items():
                fixture[part + "_hex"] = raw.hex()
                fixture[part + "_sha256"] = hashlib.sha256(raw).hexdigest()
            fixtures[name] = fixture
    return fixtures


def build(root, wrapper):
    result, output = sdk.build_role(root, wrapper, __file__, TARGET, "encoded-sparse-read-compound-replica", audit=sdk.original_sources)
    result.update(fixtures=collect(output),
                  producer_contract="12 fresh canonical MOSDOp requests: v6/v8/v9 x 4 fixed SPARSE_READ/READ compound layouts with native last-op fadvise hints and one replica-read request flag (BALANCE_READS or LOCALIZE_READS) at the head, read snap 5 and CEPH_MAXSNAP, no SnapContext, replicated NO_SHARD, default features, no replica selection, constructed replies or server execution claim",
                  status="native canonical encoder and separate fresh decoder verified; offline envelope projection, not live ProtocolV2 execution")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
