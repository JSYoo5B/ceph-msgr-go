"""Run in the pinned SDK with --work /work --wrapper /tools/mgr_osd_native_encoder.cc.

Mount tools at /tools and a private cache at /work. Save the final stdout
line as internal/proto/command/testdata/mgr-osd-native-provenance.json.
"""
import argparse
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest

HEADER = struct.Struct("<QQHHHIHQBHH")
SHAPES = {"request1": (1, 97, b""), "request2": (2, 97, b"input"),
          "reply1": (1, 98, b"output"), "reply2": (2, 98, b"")}
PARTS = ("header", "front", "middle", "data")


def collect(output):
    expected = {f"{name}.{part}.bin" for name in SHAPES for part in PARTS}
    if {p.name for p in output.iterdir()} != expected | {"ident.bin"}:
        raise RuntimeError("unexpected artifact set")
    ident = (output / "ident.bin").read_bytes()
    if not ident:
        raise RuntimeError("missing CLIENT_IDENT")
    fixtures = {}
    for name, (tid, kind, data) in SHAPES.items():
        parts = [(output / f"{name}.{part}.bin").read_bytes() for part in PARTS]
        if (parts[0] != HEADER.pack(1, tid, kind, 127, 1, 0, 0, 3, 1, 1, 0)
                or not parts[1] or parts[2] or parts[3] != data):
            raise RuntimeError("invalid command envelope " + name)
        fixtures[name] = [part.hex() for part in parts]
    return dict(ident=ident.hex(), messages=fixtures)


def build(root, wrapper):
    proof, output = build_role(root, wrapper, __file__, "mgr_osd_native_encoder", "encoded-mgr-osd")
    checkout = root / ("ceph-" + COMMIT)
    sources = ("src/messages/MCommand.h", "src/messages/MCommandReply.h", "src/msg/Message.cc",
               "src/msg/async/frames_v2.h", "src/osdc/Objecter.cc", "src/mgr/MgrStandby.cc",
               "src/mgr/BaseMgrModule.cc", "src/osd/OSD.cc", "src/ceph_osd.cc")
    proof.update(source_files_sha256={path: digest(checkout / path) for path in sources},
                 canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                 matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(proof, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
