#!/usr/bin/env python3
"""Closed opcode-inventory request oracle using the shared native SDK.

Development only: pinned LGPL-2.1 Ceph codecs and official generated config.
This produces request wire evidence for the six implemented opcodes that no
other retained native suite encodes: ISDIRTY, UNDIRTY, SET_REDIRECT,
UNSET_MANIFEST, PGNLS_FILTER and SCRUBLS. It proves request bytes only, not
dirty, manifest or scrub state, or server execution.

The archive audit covers this oracle's own source set (SOURCE_FILES): the
shared IgnoreCache set plus every out-of-line definition the new helpers
reach. is_dirty, undirty, set_redirect, unset_manifest and pg_nls (with
add_pgls_filter) are inline in osdc/Objecter.h; ObjectOperation::scrub_ls is
defined in osdc/Objecter.cc, scrub_ls_arg_t::encode in common/scrub_types.cc,
the PGNLS cookie's hobject_t::encode in common/hobject.cc and the redirect
target's object_locator_t::encode in osd/osd_types.cc.
"""
import argparse
import hashlib
import json
import pathlib
import struct
import tarfile

import native_builder as sdk

TARGET = "osd_inventory_native_encoder"
# Default implemented features without the OSD_CACHEPOOL capability (bit 35).
from native_features import FEATURES
HEADER = struct.Struct("<QQHHHIHQBHH")
# Sources compared with the pinned archive before and after the build. The
# IgnoreCache driver's own set is not changed; this oracle adds its own
# out-of-line producers and the headers that declare them.
SOURCE_FILES = sdk.SOURCE_FILES + (
    "src/osdc/Objecter.cc", "src/common/scrub_types.h", "src/common/scrub_types.cc",
    "src/common/hobject.h", "src/common/hobject.cc", "src/osd/osd_types.h",
    "src/osd/osd_types.cc", "src/include/object.h", "src/include/rados/rados_types.hpp")
SHAPES = ("isdirty", "undirty", "set-redirect", "unset-manifest",
          "pgnls-filter", "scrubls-objects", "scrubls-snapsets")
ONDISK, WRITE, READ, PGOP, RETURNVEC = 0x4, 0x20, 0x10, 0x400, 0x4000000
NOSNAP = (1 << 64) - 2
# Independent model of each closed shape: opcode, mode flag and whether it is
# a PG operation. Writes carry an explicit mtime. Sources: include/rados.h,
# osdc/Objecter.h is_dirty/undirty/set_redirect/unset_manifest/pg_nls,
# osdc/Objecter.cc scrub_ls at the pinned tag.
MODEL = {
    "isdirty": (0x121d, READ, False),
    "undirty": (0x221c, WRITE, False),
    "set-redirect": (0x2227, WRITE, False),
    "unset-manifest": (0x222a, WRITE, False),
    "pgnls-filter": (0x1506, READ, True),
    "scrubls-objects": (0x1507, READ, True),
    "scrubls-snapsets": (0x1507, READ, True),
}
MTIME = (1700000000, 123456789)


def string(value):
    raw = value.encode()
    return struct.pack("<I", len(raw)) + raw


def versioned(version, compat, body):
    return bytes([version, compat]) + struct.pack("<I", len(body)) + body


def locator(pool, key, namespace, hash_value):
    # object_locator_t v6: compat 3 unless an explicit hash is carried.
    body = struct.pack("<qi", pool, -1) + string(key) + string(namespace) + struct.pack("<q", hash_value)
    return versioned(6, 3 if hash_value == -1 else 6, body)


def empty_cursor():
    # hobject_t() as collection_list_handle_t: v4/compat3, pool INT64_MIN.
    body = string("") + string("") + struct.pack("<QIB", 0, 0, 0) + string("") + struct.pack("<q", -(1 << 63))
    return versioned(4, 3, body)


def scrub_arg(snapsets):
    # scrub_ls_arg_t v1: interval, get_snapsets, start_after name/nspace/snap, max.
    body = struct.pack("<II", 9, snapsets) + string("o") + string("n") + struct.pack("<QQ", 4, 5)
    return versioned(1, 1, body)


def expected_operations(shape):
    code = MODEL[shape][0]
    union, indata = bytes(28), b""
    if shape == "set-redirect":
        # copy_from: snapid, src_version, flags, src_fadvise_flags.
        union = struct.pack("<QQBI", NOSNAP, 5, 0, 0).ljust(28, b"\0")
        indata = string("redirect-target") + locator(7, "redirect-key", "tenant", -1)
    elif shape == "pgnls-filter":
        union = struct.pack("<QI", 2, 9).ljust(28, b"\0")
        indata = (string("pg") + string("filter") + string("plain") + string("_kx") + string("v") +
                  empty_cursor())
    elif shape.startswith("scrubls-"):
        indata = scrub_arg(1 if shape == "scrubls-snapsets" else 0)
    return [dict(code=code, flags=0, payload_len=len(indata), union_hex=union.hex(),
                 indata_hex=indata.hex(), outdata_hex="", result=0)]


def expected_identity(version, shape):
    code, mode, pg = MODEL[shape]
    features = FEATURES[version]
    flags = ONDISK | RETURNVEC | mode | (PGOP if pg else 0)
    mtime = MTIME if mode == WRITE else (0, 0)
    if pg:
        namespace = "tenant" if shape == "pgnls-filter" else ""
        return dict(features=features, flags=flags, pool=7, seed=0x44, shard=-1, raw_hash=0x44,
                    client_inc=1, reqid_inc=1, reqid_tid=77, epoch=11, locator_hash=0x44,
                    object="", key="", namespace=namespace, snap=NOSNAP, snap_seq=0, snaps=[],
                    retry_attempt=0, mtime_seconds=0, mtime_nanoseconds=0, otel_valid=False,
                    finish_decode_performed=version >= 8, second_finish_decode_needed=False,
                    operations=expected_operations(shape))
    return dict(features=features, flags=flags, pool=7, seed=0x11223344 if version == 6 else 0x44,
                shard=-1, raw_hash=0x11223344, client_inc=1, reqid_inc=1, reqid_tid=77, epoch=11,
                locator_hash=-1, object="inventory-codec", key="route-key", namespace="tenant",
                snap=NOSNAP, snap_seq=0, snaps=[], retry_attempt=0, mtime_seconds=mtime[0],
                mtime_nanoseconds=mtime[1], otel_valid=False, finish_decode_performed=version >= 8,
                second_finish_decode_needed=False, operations=expected_operations(shape))


def original_sources(root, checkout):
    """Hash every audited source after checking it equals the pinned archive."""
    result = {}
    with tarfile.open(root / "source.tar.gz", "r:gz") as archive:
        for relative in SOURCE_FILES:
            try:
                archived = archive.extractfile("ceph-" + sdk.COMMIT + "/" + relative)
            except KeyError:
                archived = None
            path = checkout / relative
            if archived is None or not path.is_file() or archived.read() != path.read_bytes():
                raise RuntimeError("native producer source differs from official archive: " + relative)
            result[relative] = sdk.digest(path)
    return result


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
    names = {f"inventory-native-v{v}-{shape}" for v in FEATURES for shape in SHAPES}
    expected_files = {name + suffix for name in names
                      for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin", ".decoded.json")}
    if {p.name for p in output.iterdir()} != expected_files:
        raise RuntimeError("native output must be exactly 21 requests x 5 files; no replies")
    fixtures = {}
    for version, features in FEATURES.items():
        if features & (1 << 35):
            raise RuntimeError("inventory requests must not carry the cache-pool capability")
        for shape in SHAPES:
            name = f"inventory-native-v{version}-{shape}"
            for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin", ".decoded.json"):
                path = output / (name + suffix)
                if not path.is_file() or path.stat().st_size > 16384:
                    raise RuntimeError("native evidence segment is missing or unbounded: " + name)
            parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                     for part in ("header", "front", "middle", "data")}
            h, front, data = parts["header"], parts["front"], parts["data"]
            if len(h) != HEADER.size or parts["middle"]:
                raise RuntimeError("native canonical request envelope differs: " + name)
            if HEADER.unpack(h) != (1, 77, 42, 127, version, 0, 0, 3, 1, 3, 0):
                raise RuntimeError("native canonical request header differs: " + name)
            decoded = json.loads((output / (name + ".decoded.json")).read_text())
            expected = expected_identity(version, shape)
            if not exact(decoded, expected):
                raise RuntimeError("fresh native decoded identity/operations differ: " + name)
            offset = 8 if version == 6 else 32
            if int.from_bytes(front[offset:offset+4], "little") != expected["flags"]:
                raise RuntimeError("native front flags disagree with decoder")
            if version >= 8 and (front[63:87] != bytes(24) or int.from_bytes(front[-8:], "little") != features):
                raise RuntimeError("native trace/features differ")
            if version == 9 and front[87:94] != bytes.fromhex("01010100000000"):
                raise RuntimeError("native v9 trace must have the invalid empty envelope")
            operations = expected["operations"]
            packed_ops = len(operations).to_bytes(2, "little") + b"".join(
                struct.pack("<HI", op["code"], op["flags"]) + bytes.fromhex(op["union_hex"]) +
                struct.pack("<I", op["payload_len"]) for op in operations)
            if front.count(packed_ops) != 1:
                raise RuntimeError("native wire op count/order/packed union differs: " + name)
            if data != b"".join(bytes.fromhex(op["indata_hex"]) for op in operations):
                raise RuntimeError("native data segment is not the ordered operation input: " + name)
            fixture = dict(version=version, shape=shape, decoded=decoded)
            for part, raw in parts.items():
                fixture[part + "_hex"] = raw.hex()
                fixture[part + "_sha256"] = hashlib.sha256(raw).hexdigest()
            fixtures[name] = fixture
    return fixtures


def build(root, wrapper):
    result, output = sdk.build_role(root, wrapper, __file__, TARGET, "encoded-inventory", audit=original_sources)
    result.update(fixtures=collect(output),
                  producer_contract="21 fresh canonical MOSDOp requests: v6/v8/v9 x 7 closed single-operation shapes (isdirty, undirty, set-redirect, unset-manifest, pgnls-filter, scrubls-objects, scrubls-snapsets) built by the native ObjectOperation helpers, head replicated NO_SHARD, default features without OSD_CACHEPOOL, no constructed replies or server execution claim; source_files_sha256 binds the inline helpers' Objecter.h and the out-of-line producers in Objecter.cc (scrub_ls), scrub_types.cc, hobject.cc and osd_types.cc to the pinned archive",
                  status="native canonical encoder and separate fresh decoder verified; offline envelope projection, not live ProtocolV2 execution")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
