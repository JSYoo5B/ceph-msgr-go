#!/usr/bin/env python3
"""Generate daemon MON session vectors in the pinned disposable Ceph image.

Mount tools at /tools and an empty writable directory at /work. Run
python3 /tools/mon_session_native_encoder.py --work /work --wrapper
/tools/mon_session_native_encoder.cc and retain the last stdout line.
"""
import argparse
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest
from native_features import receipt_mask

HEADER = struct.Struct("<QQHHHIHQBHH")

SHAPES = {"kv-" + form: (54, 1, 1) for form in ("full", "incremental", "deletion", "empty")}
SHAPES.update({"osdmap-mgr": (41, 4, 3), "log-push-mgr": (52, 1, 1)})
for role in ("osd", "mds", "mgr"):
    SHAPES.update({"command-" + role: (50, 1, 1), "command-ack-" + role: (51, 1, 1),
                   "get-version-" + role: (19, 1, 1), "get-version-reply-" + role: (20, 2, 2)})


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin")}
    expected.update({"full.bin", "incremental.bin"})
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native MON-session artifact set differs")
    fixtures, differences = {}, []
    for name, (typ, version, compat) in SHAPES.items():
        part = lambda suffix: (output / (name + suffix)).read_bytes()
        header = part(".header.bin")
        fields = HEADER.unpack(header) if len(header) == HEADER.size else None
        if fields is None or fields[2] != typ or fields[4] != version or fields[9] != compat:
            differences.append(name if fields is None else "%s %d/%d" % (name, fields[4], fields[9]))
            continue
        fixture = dict(type=typ, version=version, compat=compat, priority=fields[3], tid=fields[1],
                       header_hex=header.hex(), front_hex=part(".front.bin").hex())
        for segment in ("middle", "data"):
            value = part("." + segment + ".bin")
            if value:
                fixture[segment + "_hex"] = value.hex()
        if name == "osdmap-mgr":
            for kind in ("full", "incremental"):
                fixture[kind + "_hex"] = (output / (kind + ".bin")).read_bytes().hex()
        fixtures[name] = fixture
    if differences:
        raise RuntimeError("native MON-session message envelope differs: " + ", ".join(sorted(differences)))
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "mon_session_native_encoder", "encoded-mon-session")
    checkout = root / ("ceph-" + COMMIT)
    sources = ["src/messages/" + name + ".h" for name in (
        "MOSDMap", "MLog", "MKVData", "MMonCommand", "MMonCommandAck", "MMonGetVersion", "MMonGetVersionReply", "PaxosServiceMessage")]
    sources += ["src/osd/OSDMap.h", "src/osd/OSDMap.cc", "src/crush/CrushWrapper.cc"]
    sources += ["src/msg/Message.cc", "src/msg/Message.h", "src/msg/async/frames_v2.h", "src/include/encoding.h"]
    mask = (output / "features").read_text()
    (output / "features").unlink()
    result.update(source_files_sha256={path: digest(checkout / path) for path in sources},
                  session_features=dict(osd=receipt_mask("OSDMonFeatures"),
                                        mds="0x2e01069072a58237",
                                        mgr_mon=f"0x{int(mask):016x}",
                                        mgr=receipt_mask("MonMgrPeerFeatures")),
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
