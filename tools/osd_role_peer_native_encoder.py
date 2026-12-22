#!/usr/bin/env python3
"""Development-only OSD-role peer-traffic vectors; no product dependency.

Use the shared builder for the pinned Ceph CMake configuration,
then compile a separate wrapper (osd_role_peer_native_encoder.cc) against
that matching native library. The wrapper produces the messages of an
OSD's public sessions (client operation traffic at an accepting OSD) with
native encoders and checks each with a fresh native decoder. Run it in an
owned disposable container of the pinned image, with a writable tools
mount (the bootstrap touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/osd_role_peer_native_encoder.py --work /work \\
        --wrapper /tools/osd_role_peer_native_encoder.cc > proof.json

The last stdout line is the proof; internal/osd/testdata keeps it as
osd-role-peer-native-provenance.json.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest
from native_features import receipt_mask

HEADER = struct.Struct("<QQHHHIHQBHH")
# name: (type, version, compat, header tid)
SHAPES = {"op-v9": (42, 9, 3, 0x1122), "op-v8": (42, 8, 3, 0x1122), "op-v7": (42, 7, 3, 0x1122),
          "op-v6": (42, 6, 3, 0x1122), "op-v9-shard": (42, 9, 3, 0x2233),
          "reply-v8": (43, 8, 2, 0x1122), "reply-v8-enoent": (43, 8, 2, 0x1122), "reply-v8-redirect": (43, 8, 2, 0x1122),
          "backoff-block": (61, 1, 1, 0), "backoff-ack": (61, 1, 1, 0), "backoff-unblock": (61, 1, 1, 0),
          "watch-notify": (44, 3, 1, 0), "watch-complete": (44, 3, 1, 0), "watch-disconnect": (44, 3, 1, 0),
          "command": (97, 1, 1, 0x55), "command-reply": (98, 1, 1, 0x55), "osdmap": (41, 4, 3, 0)}
TARGET = "osd_role_peer_native_encoder"
SOURCES = ("src/messages/MOSDOp.h", "src/messages/MOSDOpReply.h", "src/messages/MOSDBackoff.h",
           "src/messages/MWatchNotify.h", "src/messages/MCommand.h", "src/messages/MCommandReply.h",
           "src/messages/MOSDMap.h", "src/messages/MOSDFastDispatchOp.h", "src/osd/osd_types.h",
           "src/osd/osd_types.cc", "src/common/hobject.h", "src/common/hobject.cc", "src/common/tracer.h",
           "src/include/rados.h", "src/include/encoding.h", "src/msg/Message.cc", "src/msg/async/frames_v2.h")


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in (".front.bin", ".header.bin", ".data.bin")}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native OSD-role peer artifact set differs")
    fixtures = {}
    for name, (typ, version, compat, tid) in SHAPES.items():
        front = (output / (name + ".front.bin")).read_bytes()
        header = (output / (name + ".header.bin")).read_bytes()
        data = (output / (name + ".data.bin")).read_bytes()
        fields = HEADER.unpack(header) if len(header) == HEADER.size else None
        if fields is None or fields[1:5] != (tid, typ, 127, version) or fields[9] != compat or not front:
            raise RuntimeError("native OSD-role peer message envelope differs: " + name)
        fixtures[name] = dict(type=typ, version=version, compat=compat, tid=tid, front_hex=front.hex(),
                              data_hex=data.hex(), header_hex=header.hex(),
                              front_sha256=hashlib.sha256(front).hexdigest())
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "osd_role_peer_native_encoder", "encoded-osd-role-peer")
    checkout = root / ("ceph-" + COMMIT)
    result.update(source_files_sha256={path: digest(checkout / path) for path in SOURCES},
                  osd_public_session_features=receipt_mask("OSDPublicFeatures"),
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
