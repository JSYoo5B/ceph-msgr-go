#!/usr/bin/env python3
"""Development-only MDS daemon-role control vectors; no product dependency.

Use the shared builder for the pinned Ceph CMake configuration,
then compile a separate wrapper (mds_role_native_encoder.cc) against that
matching native library. The wrapper produces the MON control messages of
the MDS daemon role, those an MDS sends (MMDSBeacon in the boot and standby
states, MMDSLoadTargets, MRemoveSnaps) and those a MON answers with
(MMDSBeacon, MRemoveSnaps, the null MMDSMap and a standby's own null
MMDSMap), with native encoders, and checks each with a fresh native
decoder. Run it in an owned disposable container of the pinned image, with
a writable tools mount (the bootstrap touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/mds_role_native_encoder.py --work /work \\
        --wrapper /tools/mds_role_native_encoder.cc > proof.json

The last stdout line is the proof; internal/mds/testdata keeps it as
mds-role-native-provenance.json.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest

HEADER = struct.Struct("<QQHHHIHQBHH")
# name: (type, version, compat, priority)
SHAPES = {"beacon-boot": (100, 8, 6, 196), "beacon-standby": (100, 8, 6, 196), "beacon-reply": (100, 8, 6, 196),
          "load-targets": (0x20a, 1, 1, 127), "remove-snaps": (90, 1, 1, 127), "remove-snaps-reply": (90, 1, 1, 127),
          "mdsmap-null": (21, 2, 1, 127), "mdsmap-standby": (21, 2, 1, 127)}


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in
                (".front.bin", ".middle.bin", ".data.bin", ".header.bin", ".decoded.json")}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native MDS role artifact set differs")
    fixtures = {}
    for name, (typ, version, compat, priority) in SHAPES.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                 for part in ("front", "middle", "data", "header")}
        fields = HEADER.unpack(parts["header"]) if len(parts["header"]) == HEADER.size else None
        if (fields is None or fields[1] != 0 or fields[2:5] != (typ, priority, version) or fields[9] != compat or
                parts["middle"] or parts["data"] or not parts["front"]):
            raise RuntimeError("native MDS role message envelope differs: " + name)
        decoded = json.loads((output / (name + ".decoded.json")).read_bytes())
        fixtures[name] = dict(type=typ, version=version, compat=compat, priority=priority, decoded=decoded)
        for part, raw in parts.items():
            fixtures[name][part + "_hex"] = raw.hex()
            fixtures[name][part + "_sha256"] = hashlib.sha256(raw).hexdigest()
    if fixtures["remove-snaps"]["front_hex"] != fixtures["remove-snaps-reply"]["front_hex"]:
        raise RuntimeError("native MRemoveSnaps reply differs from its request")
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "mds_role_native_encoder", "encoded-mds-role")
    checkout = root / ("ceph-" + COMMIT)
    result.update(source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/messages/MMDSBeacon.h", "src/messages/MMDSLoadTargets.h",
                                        "src/messages/MMDSMap.h", "src/messages/MRemoveSnaps.h",
                                        "src/messages/PaxosServiceMessage.h", "src/mds/MDSMap.h", "src/mds/MDSMap.cc",
                                        "src/mon/MDSMonitor.cc", "src/mon/OSDMonitor.cc",
                                        "src/msg/Message.cc", "src/msg/async/frames_v2.h")},
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
