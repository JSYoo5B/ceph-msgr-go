#!/usr/bin/env python3
"""Closed COPY_FROM/COPY_FROM2 request oracle for the admitted v8/v9 shapes.

Development only: pinned LGPL-2.1 Ceph codecs and official generated config,
through the unchanged shared native SDK helper. This produces request wire
evidence (Objecter copy_from, copy_from2, setxattr, rmxattr and MOSDOp
v6/v8/v9), not copy execution or any server result. Existing producers,
drivers and proofs, the v6 copy-from-native.json included, are unchanged.
"""
import argparse
import hashlib
import json
import pathlib
import struct

import native_builder as sdk

TARGET = "osd_copy_from_admitted_native_encoder"
from native_features import FEATURES
HEADER = struct.Struct("<QQHHHIHQBHH")
MODERN = ("copy-head", "copy2-head", "copy2-truncate", "copy-snapshot", "copy2-snapshot",
          "copy-read-flags", "copy2-read-flags-truncate", "copy2-truncate-xattrs", "copy-shard")
# v6 only for the shapes copy-from-native.json does not hold.
LEGACY = ("copy-read-flags", "copy2-read-flags-truncate", "copy2-truncate-xattrs")
SHAPES = {6: LEGACY, 8: MODERN, 9: MODERN}
ONDISK, WRITE, RETURNVEC = 0x4, 0x20, 0x4000000
COPY_FROM, COPY_FROM2, SETXATTR, RMXATTR = 0x221a, 0x222d, 0x2301, 0x2304
IGNORE_OVERLAY, IGNORE_CACHE, MAP_SNAP_CLONE, TRUNCATE_SEQ = 2, 4, 8, 32
READ_FLAGS = IGNORE_OVERLAY | IGNORE_CACHE | MAP_SNAP_CLONE
FADVISE_SEQUENTIAL = 0x8
NOSNAP = (1 << 64) - 2
VERSION = 0x0102030405060708
SOURCE = b"src\x01\xc3\xa9"
FLAGS = ONDISK | RETURNVEC | WRITE
# Independent model of each closed shape: opcode, snap, source version, copy
# flags, truncate sequence and size, source fadvise, xattr suffix, shard.
MODEL = {
    "copy-head": (COPY_FROM, NOSNAP, 0, 0, 0, 0, 0, False, -1),
    "copy2-head": (COPY_FROM2, NOSNAP, 0, 0, 0, 0, 0, False, -1),
    "copy2-truncate": (COPY_FROM2, NOSNAP, 0, TRUNCATE_SEQ, 9, 0xfedcba98, 0, False, -1),
    "copy-snapshot": (COPY_FROM, 6, VERSION, 0, 0, 0, FADVISE_SEQUENTIAL, False, -1),
    "copy2-snapshot": (COPY_FROM2, 6, VERSION, 0, 0, 0, FADVISE_SEQUENTIAL, False, -1),
    "copy-read-flags": (COPY_FROM, 6, VERSION, READ_FLAGS, 0, 0, FADVISE_SEQUENTIAL, False, -1),
    "copy2-read-flags-truncate": (COPY_FROM2, 6, VERSION, READ_FLAGS | TRUNCATE_SEQ, 9, 0xfedcba98,
                                  FADVISE_SEQUENTIAL, False, -1),
    "copy2-truncate-xattrs": (COPY_FROM2, NOSNAP, 0, TRUNCATE_SEQ, 9, 0xfedcba98, 0, True, -1),
    "copy-shard": (COPY_FROM, NOSNAP, 0, 0, 0, 0, 0, False, 2),
}
XATTR_NAME, XATTR_VALUE, XATTR_REMOVED = b"user.copy", b"v\x00\xff", b"user.old"


def string(raw):
    return struct.pack("<I", len(raw)) + raw


def locator(pool, key, namespace):
    """object_locator_t ENCODE_START(6, 3): pool, preferred -1, key, nspace, hash -1."""
    body = struct.pack("<qi", pool, -1) + string(key) + string(namespace) + struct.pack("<q", -1)
    return struct.pack("<BBI", 6, 3, len(body)) + body


def copy_indata(shape):
    """The native builder's indata: COPY_FROM2 always appends the truncate pair."""
    code, _, _, _, sequence, size, _, _, _ = MODEL[shape]
    data = string(SOURCE) + locator(8, b"source-key", b"source-ns")
    if code == COPY_FROM2:
        data += struct.pack("<IQ", sequence, size)
    return data


def expected_operations(shape):
    code, snap, version, flags, _, _, fadvise, xattrs, _ = MODEL[shape]
    data = copy_indata(shape)
    union = struct.pack("<QQBI7x", snap, version, flags, fadvise)
    ops = [dict(code=code, flags=0, payload_len=len(data), union_hex=union.hex(),
                indata_hex=data.hex(), outdata_hex="", result=0)]
    if xattrs:
        for opcode, name, value in ((SETXATTR, XATTR_NAME, XATTR_VALUE), (RMXATTR, XATTR_REMOVED, b"")):
            ops.append(dict(code=opcode, flags=0, payload_len=len(name) + len(value),
                            union_hex=(struct.pack("<IIBB", len(name), len(value), 0, 0) + bytes(18)).hex(),
                            indata_hex=(name + value).hex(), outdata_hex="", result=0))
    return ops


def expected_copy(shape):
    _, snap, version, flags, sequence, size, fadvise, _, _ = MODEL[shape]
    return dict(object_hex=SOURCE.hex(), pool=8, key_hex=b"source-key".hex(),
                namespace_hex=b"source-ns".hex(), hash=-1, snap=snap, version=version,
                flags=flags, fadvise=fadvise, truncate_sequence=sequence, truncate_size=size)


def exact(got, want):
    # bool is an int subclass: preserve JSON type as part of the proof contract.
    if type(got) is not type(want):
        return False
    if isinstance(want, dict):
        return got.keys() == want.keys() and all(exact(got[k], v) for k, v in want.items())
    if isinstance(want, list):
        return len(got) == len(want) and all(exact(a, b) for a, b in zip(got, want))
    return got == want


def names():
    return [f"copy-from-native-v{v}-{shape}" for v in FEATURES for shape in SHAPES[v]]


def collect(output):
    suffixes = (".header.bin", ".front.bin", ".middle.bin", ".data.bin", ".decoded.json")
    if {p.name for p in output.iterdir()} != {name + s for name in names() for s in suffixes}:
        raise RuntimeError("native output must be exactly 21 requests x 5 files; no replies")
    fixtures = {}
    for version, features in FEATURES.items():
        for shape in SHAPES[version]:
            name = f"copy-from-native-v{version}-{shape}"
            for suffix in suffixes:
                path = output / (name + suffix)
                if not path.is_file() or path.stat().st_size > 16384:
                    raise RuntimeError("native evidence segment is missing or unbounded: " + name)
            parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                     for part in ("header", "front", "middle", "data")}
            h, front, data = parts["header"], parts["front"], parts["data"]
            if len(h) != HEADER.size or HEADER.unpack(h) != (1, 77, 42, 127, version, 0, 0, 3, 1, 3, 0) or parts["middle"]:
                raise RuntimeError("native canonical request envelope differs: " + name)
            xattrs, shard = MODEL[shape][7], MODEL[shape][8]
            operations = expected_operations(shape)
            decoded = json.loads((output / (name + ".decoded.json")).read_text())
            expected = dict(features=features, flags=FLAGS, pool=7,
                            seed=0x11223344 if version == 6 else 0x44, shard=shard,
                            raw_hash=0x11223344, client_inc=1, reqid_inc=1, reqid_tid=77,
                            epoch=11, locator_hash=-1, object="copy-codec", key="route-key",
                            namespace="tenant", snap=NOSNAP, snap_seq=7 if xattrs else 0,
                            snaps=[7, 5, 2] if xattrs else [], retry_attempt=0,
                            mtime_seconds=1700000000, mtime_nanoseconds=5, otel_valid=False,
                            finish_decode_performed=version >= 8, second_finish_decode_needed=False,
                            operations=operations, copy_from=expected_copy(shape))
            if not exact(decoded, expected):
                raise RuntimeError("fresh native decoded copy identity/operation/input differs: " + name)
            offset = 8 if version == 6 else 32
            if int.from_bytes(front[offset:offset+4], "little") != FLAGS:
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
                raise RuntimeError("native data segment differs from the modeled indata: " + name)
            fixture = dict(version=version, shape=shape, decoded=decoded)
            for part, raw in parts.items():
                fixture[part + "_hex"] = raw.hex()
                fixture[part + "_sha256"] = hashlib.sha256(raw).hexdigest()
            fixtures[name] = fixture
    return fixtures


def build(root, wrapper):
    result, output = sdk.build_role(root, wrapper, __file__, TARGET, "encoded-copy-from-admitted", audit=sdk.original_sources)
    result.update(fixtures=collect(output),
                  producer_contract="21 fresh canonical MOSDOp requests: v8 and v9 x 9 admitted COPY_FROM/COPY_FROM2 shapes (head, flagless COPY_FROM2, truncate, snapshot with version and fadvise, source-read flags, read flags with truncate, truncate with a SETXATTR/RMXATTR suffix under a write SnapContext, an erasure-coded shard) and v6 x the 3 shapes without a v6 vector, built by Objecter copy_from/copy_from2/setxattr/rmxattr with WRITE derived from the operation modes, default features, no constructed replies or server execution claim",
                  status="native canonical encoder and separate fresh decoder verified; offline envelope projection, not live ProtocolV2 execution")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
