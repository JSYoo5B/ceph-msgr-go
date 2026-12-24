#!/usr/bin/env python3
"""Development-only MGR daemon message vectors; no product dependency.

Use the shared builder for the pinned Ceph CMake configuration,
then compile a separate wrapper (mgr_messages_native_encoder.cc) against that
matching native library. The wrapper produces the messages a MGR receives
(MMgrOpen, MMgrUpdate, MMgrReport, MMgrClose, MPGStats, MMgrCommand,
MCommand) and sends (MMgrConfigure, MMgrCommandReply, MCommandReply) with
native encoders and checks each with a fresh native decoder; MPGStats is
also dumped by its native formatter. Run it in an owned disposable container
of the pinned image, with a writable tools mount (the bootstrap touches its
wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/mgr_messages_native_encoder.py --work /work \\
        --wrapper /tools/mgr_messages_native_encoder.cc > proof.json

The last stdout line is the proof; internal/msgr/testdata keeps it as
mgr-messages-native-provenance.json.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest

HEADER = struct.Struct("<QQHHHIHQBHH")
# name: (type, version, compat, tid, has data)
SHAPES = {"open-osd": (0x700, 3, 1, 0, False), "open-service": (0x700, 3, 1, 0, False),
          "update-metadata": (0x70b, 2, 1, 0, False), "update-plain": (0x70b, 2, 1, 0, False),
          "close": (0x708, 1, 1, 0, False),
          "report-declare": (0x702, 9, 1, 0, False), "report-second": (0x702, 9, 1, 0, False),
          "report-populated": (0x702, 9, 1, 0, False), "report-mds-metric": (0x702, 9, 1, 0, False),
          "pgstats-ns": (87, 2, 1, 0, False), "pgstats": (87, 2, 1, 0, False), "pgstats-acceptor": (87, 2, 1, 0, False),
          "mgr-command": (0x709, 1, 1, 7, True), "tell-command": (97, 1, 1, 9, True),
          "mgr-command-reply": (0x70a, 1, 1, 7, True), "tell-command-reply": (98, 1, 1, 9, True),
          "configure-plain": (0x701, 4, 1, 0, False), "configure-osd-queries": (0x701, 4, 1, 0, False),
          "configure-mds": (0x701, 4, 1, 0, False), "configure-mds-nopacific": (0x701, 4, 1, 0, False)}
for name in ("open-mon", "open-mon-service", "open-mds", "open-mgr"):
    SHAPES[name] = SHAPES["open-osd"]
for name in ("report-mon", "report-mgr", "report-mds-populated"):
    SHAPES[name] = SHAPES["report-declare"]
SHAPES["update-mon"] = SHAPES["update-metadata"]
SHAPES["configure-mds-populated"] = SHAPES["configure-mds"]
# Hand-cut fronts the native decoder refused; they carry no envelope.
REFUSED = {"report-truncated": 0x702, "pgstats-truncated": 87}


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in
                (".front.bin", ".middle.bin", ".data.bin", ".header.bin", ".decoded.json")}
    expected |= {name + suffix for name in REFUSED for suffix in (".front.bin", ".decoded.json")}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native MGR message artifact set differs")
    fixtures = {}
    for name, (typ, version, compat, tid, data) in SHAPES.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                 for part in ("front", "middle", "data", "header")}
        fields = HEADER.unpack(parts["header"]) if len(parts["header"]) == HEADER.size else None
        if (fields is None or fields[1] != tid or fields[2:5] != (typ, 127, version) or fields[9] != compat or
                parts["middle"] or bool(parts["data"]) != data or not parts["front"]):
            raise RuntimeError("native MGR message envelope differs: " + name)
        decoded = json.loads((output / (name + ".decoded.json")).read_bytes())
        fixtures[name] = dict(type=typ, version=version, compat=compat, tid=tid, decoded=decoded)
        for part, raw in parts.items():
            fixtures[name][part + "_hex"] = raw.hex()
            fixtures[name][part + "_sha256"] = hashlib.sha256(raw).hexdigest()
    for name, typ in REFUSED.items():
        decoded = json.loads((output / (name + ".decoded.json")).read_bytes())
        if (not isinstance(decoded, dict) or decoded.keys() != {"native_refused"} or
                decoded["native_refused"] is not True):
            raise RuntimeError("native refusal receipt differs: " + name)
        raw = (output / (name + ".front.bin")).read_bytes()
        fixtures[name] = dict(type=typ, decoded=decoded, front_hex=raw.hex(), front_sha256=hashlib.sha256(raw).hexdigest())
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "mgr_messages_native_encoder", "encoded-mgr-messages")
    checkout = root / ("ceph-" + COMMIT)
    result.update(source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/messages/MMgrOpen.h", "src/messages/MMgrUpdate.h",
                                        "src/messages/MMgrReport.h", "src/messages/MMgrClose.h",
                                        "src/messages/MMgrConfigure.h", "src/messages/MMgrCommand.h",
                                        "src/messages/MMgrCommandReply.h", "src/messages/MCommand.h",
                                        "src/messages/MCommandReply.h", "src/messages/MPGStats.h",
                                        "src/messages/PaxosServiceMessage.h", "src/mgr/MetricTypes.h",
                                        "src/mgr/OSDPerfMetricTypes.h", "src/mgr/MDSPerfMetricTypes.h", "src/mgr/DaemonHealthMetric.h",
                                        "src/osd/osd_types.h", "src/osd/osd_types.cc", "src/common/histogram.cc",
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
