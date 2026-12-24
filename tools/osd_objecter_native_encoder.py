"""Generate OSD objecter requests, COPY_GET output and cluster maps.

Run in the pinned SDK container with tools mounted at /tools and a private
cache at /work. Pass --work /work --wrapper /tools/osd_objecter_native_encoder.cc.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest

HEADER = struct.Struct("<QQHHHIHQBHH")
# name: (TID, operation codes)
SHAPES = {"get": (1, [0x121e]), "continue": (2, [0x1208, 0x121e]),
          "snaps": (3, [0x120a]), "call": (4, [0x1401]),
          "delete": (5, [0x2205]), "flush": (6, [0x221a])}
BLOBS = ("complete", "partial", "missing", "opaque", "reencoded")
TYPE, VERSION, COMPAT, PRIORITY, INCARNATION = 42, 6, 3, 127, 7


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in
                (".front.bin", ".middle.bin", ".data.bin", ".header.bin", ".decoded.json")}
    expected.update(name + ".bin" for name in BLOBS)
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native OSD objecter artifact set differs")
    fixtures = {}
    for name, (tid, codes) in SHAPES.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                 for part in ("front", "middle", "data", "header")}
        fields = HEADER.unpack(parts["header"]) if len(parts["header"]) == HEADER.size else None
        if (fields is None or fields[1] != tid or fields[2:5] != (TYPE, PRIORITY, VERSION) or fields[9] != COMPAT or
                parts["middle"] or not parts["front"]):
            raise RuntimeError("native OSD objecter message envelope differs: " + name)
        decoded = json.loads((output / (name + ".decoded.json")).read_bytes())
        if decoded != {"reqid": "osd.3.%d:%d" % (INCARNATION, tid), "tid": tid, "client_inc": INCARNATION, "ops": codes}:
            raise RuntimeError("native OSD objecter request identity differs: " + name)
        fixtures[name] = dict(type=TYPE, version=VERSION, compat=COMPAT, priority=PRIORITY, tid=tid, decoded=decoded)
        for part, raw in parts.items():
            fixtures[name][part + "_hex"] = raw.hex()
            fixtures[name][part + "_sha256"] = hashlib.sha256(raw).hexdigest()
    for name in BLOBS:
        raw = (output / (name + ".bin")).read_bytes()
        if not raw:
            raise RuntimeError("empty native output")
        fixtures[name] = {"data_hex": raw.hex(), "data_sha256": hashlib.sha256(raw).hexdigest()}
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "osd_objecter_native_encoder", "encoded-osd-objecter")
    checkout = root / ("ceph-" + COMMIT)
    result.update(objecter_features="2a00041850809336", cluster_features="2a04440011a1ea37",
                  source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/messages/MOSDOp.h", "src/msg/Message.cc", "src/msg/async/frames_v2.h",
                                        "src/osdc/Objecter.h", "src/osd/osd_types.h", "src/osd/PrimaryLogPG.cc",
                                        "src/messages/MOSDMap.h", "src/osdc/Objecter.cc", "src/osd/osd_types.cc")},
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
