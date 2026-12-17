#!/usr/bin/env python3
"""Development-only MDS daemon-role OSD request vectors; no product dependency.

Use the shared builder for the pinned Ceph CMake configuration,
then compile a separate wrapper (mds_role_osd_native_encoder.cc) against
that matching native library. The wrapper produces MOSDOp as an MDS's
Objecter builds it on an OSD session with the MDS role's OSD mask (a
journal append, a dirfrag commit, a backtrace store and a dirfrag fetch,
with the MDS incarnation and consecutive TIDs), and checks each with a
fresh native decoder whose message source is mds.1. Run it in an owned
disposable container of the pinned image, with a writable tools mount (the
bootstrap touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/mds_role_osd_native_encoder.py --work /work \\
        --wrapper /tools/mds_role_osd_native_encoder.cc > proof.json

The last stdout line is the proof; internal/mds/testdata keeps it as
mds-role-osd-native-provenance.json.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest

HEADER = struct.Struct("<QQHHHIHQBHH")
# name: (TID, operation codes)
SHAPES = {"mds-osd-journal-write": (1, [0x2201]),
          "mds-osd-dirfrag-commit": (2, [0x220d, 0x2216, 0x2215, 0x2218]),
          "mds-osd-backtrace-store": (3, [0x2301]),
          "mds-osd-dirfrag-fetch": (4, [0x1213, 0x1212, 0x1301])}
TYPE, VERSION, COMPAT, PRIORITY, INCARNATION = 42, 6, 3, 127, 7


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in
                (".front.bin", ".middle.bin", ".data.bin", ".header.bin", ".decoded.json")}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native MDS role OSD artifact set differs")
    fixtures = {}
    for name, (tid, codes) in SHAPES.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                 for part in ("front", "middle", "data", "header")}
        fields = HEADER.unpack(parts["header"]) if len(parts["header"]) == HEADER.size else None
        if (fields is None or fields[1] != tid or fields[2:5] != (TYPE, PRIORITY, VERSION) or fields[9] != COMPAT or
                parts["middle"] or not parts["front"]):
            raise RuntimeError("native MDS role OSD message envelope differs: " + name)
        decoded = json.loads((output / (name + ".decoded.json")).read_bytes())
        if decoded != {"reqid": "mds.1.%d:%d" % (INCARNATION, tid), "tid": tid, "client_inc": INCARNATION, "ops": codes}:
            raise RuntimeError("native MDS role OSD request identity differs: " + name)
        fixtures[name] = dict(type=TYPE, version=VERSION, compat=COMPAT, priority=PRIORITY, tid=tid, decoded=decoded)
        for part, raw in parts.items():
            fixtures[name][part + "_hex"] = raw.hex()
            fixtures[name][part + "_sha256"] = hashlib.sha256(raw).hexdigest()
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "mds_role_osd_native_encoder", "encoded-mds-role-osd")
    checkout = root / ("ceph-" + COMMIT)
    result.update(source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/messages/MOSDOp.h", "src/msg/Message.cc", "src/msg/async/frames_v2.h",
                                        "src/osdc/Objecter.h", "src/osd/osd_types.h", "src/mds/CDir.cc",
                                        "src/mds/CInode.cc", "src/osdc/Journaler.cc")},
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
