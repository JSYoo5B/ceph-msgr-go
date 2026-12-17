#!/usr/bin/env python3
"""Closed native ENFORCE_SNAPC oracle using the shared native SDK.

Development only: pinned LGPL-2.1 Ceph encoders/decoders and official generated
configuration. No native product dependency; no fake or decoded producer input.

"""
import argparse
import hashlib
import json
import pathlib
import struct

import native_builder as sdk

TARGET = "osd_enforce_snap_context_native_encoder"
from native_features import FEATURES
HEADER = struct.Struct("<QQHHHIHQBHH")
CONTEXTS = {"empty": (0, []), "nonempty": (7, [7, 5])}


def collect(output):
    names = {f"enforce-snap-context-native-v{v}-{context}-{mode}"
             for v in FEATURES for context in CONTEXTS for mode in ("normal", "enforce")}
    if {p.name[:-10] for p in output.glob("*.front.bin")} != names:
        raise RuntimeError("native vector set is not exactly 3 versions x 2 contexts x 2 flags")
    fixtures = {}
    for version, features in FEATURES.items():
        if features & (1 << 35):
            raise RuntimeError("unrelated cache-pool capability must be absent")
        for context, (seq, snaps) in CONTEXTS.items():
            for enforce in (False, True):
                name = f"enforce-snap-context-native-v{version}-{context}-{'enforce' if enforce else 'normal'}"
                parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                         for part in ("header", "front", "middle", "data")}
                h, front, data = parts["header"], parts["front"], parts["data"]
                if len(h) != HEADER.size or HEADER.unpack(h) != (1, 77, 42, 127, version, 0, 0, 3, 1, 3, 0) or parts["middle"]:
                    raise RuntimeError("native envelope differs: " + name)
                decoded = json.loads((output / (name + ".decoded.json")).read_text())
                flags = 4 | 0x4000000 | 32 | 0x40 | (0x100000 if enforce else 0)
                expected = dict(features=features, flags=flags, pool=7,
                                seed=0x11223344 if version == 6 else 0x44, shard=-1,
                                raw_hash=0x11223344, client_inc=1, reqid_inc=1, reqid_tid=77,
                                epoch=11, locator_hash=-1, object="enforce-snapc-codec", key="route-key",
                                namespace="tenant", snap=(1 << 64)-2, snap_seq=seq, snaps=snaps, retry_attempt=0,
                                mtime_seconds=1700000000, mtime_nanoseconds=5,
                                otel_valid=False, finish_decode_performed=version >= 8, second_finish_decode_needed=False)
                for field, value in expected.items():
                    if decoded.get(field) != value or type(decoded.get(field)) is not type(value):
                        raise RuntimeError("native decoder identity/snapshot/flags differ: " + name + ":" + field)
                if any(type(v) is not int for v in decoded["snaps"]):
                    raise RuntimeError("native snapshot IDs must be exact integers")
                offset = 8 if version == 6 else 32
                if int.from_bytes(front[offset:offset+4], "little") != flags:
                    raise RuntimeError("native flags disagree with decoder")
                if version >= 8 and (front[63:87] != bytes(24) or int.from_bytes(front[-8:], "little") != features):
                    raise RuntimeError("native trace/features differ")
                if version == 9 and front[87:94] != bytes.fromhex("01010100000000"):
                    raise RuntimeError("native v9 trace is not the invalid empty envelope")
                payload = b"\x00\xffA\n"
                union = struct.pack("<QQ", 0, 4) + bytes(12)
                if decoded.get("operation") != dict(code=0x2202, flags=0, offset=0, length=4, payload_len=4,
                                                   union_hex=union.hex(), indata_hex=payload.hex()) or data != payload:
                    raise RuntimeError("native standalone WRITEFULL differs: " + name)
                fixture = dict(version=version, context=context, enforce_snap_context=enforce, decoded=decoded)
                for part, raw in parts.items():
                    fixture[part + "_hex"] = raw.hex()
                    fixture[part + "_sha256"] = hashlib.sha256(raw).hexdigest()
                fixtures[name] = fixture
            normal = bytes.fromhex(fixtures[f"enforce-snap-context-native-v{version}-{context}-normal"]["front_hex"])
            enforced = bytearray(bytes.fromhex(fixtures[f"enforce-snap-context-native-v{version}-{context}-enforce"]["front_hex"]))
            enforced[offset:offset+4] = normal[offset:offset+4]
            if normal != enforced:
                raise RuntimeError("normal/ENFORCE_SNAPC differ beyond flag0x100000")
    return fixtures


def build(root, wrapper):
    result, output = sdk.build_role(root, wrapper, __file__, TARGET, "encoded-enforce-snap-context", audit=sdk.original_sources)
    result.update(fixtures=collect(output),
                  producer_contract="12 fresh canonical MOSDOp objects: v6/v8/v9 WRITEFULL, head replicated NO_SHARD, ORDERSNAP and empty/nonempty SnapContext, identical default features with only ENFORCE_SNAPC changed",
                  status="native canonical encoder and separate fresh decoder verified; offline envelope projection, not live ProtocolV2 execution")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
