#!/usr/bin/env python3
"""Development-only client-traffic vectors for an accepting MDS; no product dependency.

Use the shared builder for the pinned Ceph CMake configuration,
then compile a separate wrapper (mds_server_native_encoder.cc) against that
matching native library. The wrapper produces, with native encoders and the
session features a stock client and MDS negotiate, the client-traffic
messages the CLIENT-side vectors do not already cover: MClientRequest with
request head versions 1 and 2, MClientReconnect 3, MClientReclaim RESET and
FINISH and MClientMetrics as a stock client sends them, and MClientCaps
without MDS_INLINE_DATA and MClientReclaimReply as a stock MDS sends them.
Each is checked with a
fresh native decoder. Run it in an owned disposable container of the pinned
image, with a writable tools mount (the bootstrap touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/mds_server_native_encoder.py --work /work \\
        --wrapper /tools/mds_server_native_encoder.cc > proof.json

The last stdout line is the proof; internal/mds/testdata keeps it as
mds-server-native-provenance.json.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest

HEADER = struct.Struct("<QQHHHIHQBHH")
# name: (type, version, compat, priority, tid, segments present besides front)
SHAPES = {
    "request-head-v1": (24, 6, 1, 127, 0x51, ()),
    "request-head-v2": (24, 6, 1, 127, 0x52, ("data",)),
    "reconnect-v3": (23, 3, 3, 127, 0, ("data",)),
    "reclaim-reset": (27, 1, 1, 127, 0, ()),
    "reclaim-finish": (27, 1, 1, 127, 0, ()),
    "metrics": (29, 1, 1, 195, 0, ()),
    "caps-grant-no-inline": (0x310, 12, 1, 127, 0, ()),
    "reclaim-reply": (28, 1, 1, 127, 0, ()),
}
PARTS = ("front", "middle", "data", "header")


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in
                (".front.bin", ".middle.bin", ".data.bin", ".header.bin", ".decoded.json", ".features.txt")}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native client-traffic artifact set differs")
    fixtures = {}
    for name, (typ, version, compat, priority, tid, segments) in SHAPES.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes() for part in PARTS}
        fields = HEADER.unpack(parts["header"]) if len(parts["header"]) == HEADER.size else None
        front_ok = bool(parts["front"]) != (name == "reconnect-v3")
        if (fields is None or fields[0] != 1 or fields[1] != tid or fields[2:5] != (typ, priority, version) or
                fields[7] != 3 or fields[9] != compat or not front_ok or
                bool(parts["middle"]) != ("middle" in segments) or bool(parts["data"]) != ("data" in segments)):
            raise RuntimeError("native client-traffic message envelope differs: " + name)
        features = (output / (name + ".features.txt")).read_text().strip()
        if not features.isdigit():
            raise RuntimeError("native client-traffic features differ: " + name)
        decoded = json.loads((output / (name + ".decoded.json")).read_bytes())
        fixtures[name] = dict(type=typ, version=version, compat=compat, priority=priority, tid=tid,
                              features=int(features), decoded=decoded)
        for part, raw in parts.items():
            fixtures[name][part + "_hex"] = raw.hex()
            fixtures[name][part + "_sha256"] = hashlib.sha256(raw).hexdigest()
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "mds_server_native_encoder", "encoded-mds-server")
    checkout = root / ("ceph-" + COMMIT)
    result.update(source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/messages/MClientRequest.h", "src/messages/MClientReconnect.h",
                                        "src/messages/MClientReclaim.h", "src/messages/MClientReclaimReply.h",
                                        "src/messages/MClientMetrics.h", "src/messages/MClientCaps.h",
                                        "src/include/cephfs/metrics/Types.h",
                                        "src/include/ceph_fs.h", "src/mds/mdstypes.cc",
                                        "src/msg/msg_types.h", "src/msg/Message.cc", "src/msg/async/frames_v2.h")},
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
