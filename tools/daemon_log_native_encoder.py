#!/usr/bin/env python3
"""Generate daemon MON session vectors in the pinned disposable Ceph image.

Mount tools at /tools and an empty writable directory at /work. Run
python3 /tools/daemon_log_native_encoder.py --work /work --wrapper
/tools/daemon_log_native_encoder.cc and retain the last stdout line.
"""
import argparse
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest


HEADER = struct.Struct("<QQHHHIHQBHH")

ROLES = ("osd", "mds", "mgr")
SHAPES = {kind + "-" + role: (typ, 1, 1) for role in ROLES
          for kind, typ in (("log", 52), ("log-ack", 53), ("config", 62))}


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin")}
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
        fixtures[name] = fixture
    if differences:
        raise RuntimeError("native MON-session message envelope differs: " + ", ".join(sorted(differences)))
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "daemon_log_native_encoder", "encoded-mon-session")
    checkout = root / ("ceph-" + COMMIT)
    sources = ["src/messages/" + name + ".h" for name in ("MLog", "MLogAck", "MConfig", "PaxosServiceMessage")]
    sources += ["src/common/LogEntry.h", "src/common/LogEntry.cc", "src/msg/Message.cc", "src/msg/async/frames_v2.h"]
    masks = {}
    for role in ROLES:
        path = output / (role + ".mask")
        masks[role] = f"0x{int(path.read_text()):016x}"
        path.unlink()
    result.update(source_files_sha256={path: digest(checkout / path) for path in sources},
                  session_features=masks,
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
