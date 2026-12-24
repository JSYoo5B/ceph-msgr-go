#!/usr/bin/env python3
"""Development-only MGR daemon-role control vectors; no product dependency.

Use the shared builder for the pinned Ceph CMake configuration,
then compile a separate wrapper (mgr_daemon_native_encoder.cc) against that
matching native library. The wrapper produces MMgrBeacon, MMgrMap,
MMgrDigest, MAuth and MAuthReply vectors with native encoders and checks each
with a fresh native decoder. Run it in an owned disposable container of the
pinned image:

    docker run --rm -v <cache>:/work -v <writable-tools-copy>:/tools <image> \
        python3 /tools/mgr_daemon_native_encoder.py --work /work \
        --wrapper /tools/mgr_daemon_native_encoder.cc > proof.json

The last stdout line is the proof; internal/proto/maps/testdata keeps it as
mgr-daemon-native-provenance.json.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest

HEADER = struct.Struct("<QQHHHIHQBHH")
# name: (type, version, compat)
SHAPES = {"beacon-standby": (0x703, 11, 8), "beacon-active": (0x703, 11, 8),
          "mgrmap-populated": (0x704, 1, 1), "mgrmap-empty": (0x704, 1, 1),
          "mgrmap-null": (0x704, 1, 1), "mgrmap-legacy": (0x704, 1, 1),
          "digest-populated": (0x705, 1, 1), "digest-empty": (0x705, 1, 1),
          "auth-rotating-request": (17, 1, 1), "auth-rotating-reply": (18, 1, 1),
          "auth-rotating-reply-aes": (18, 1, 1), "auth-reply-refused": (18, 1, 1)}
# Hand-cut fronts the native decoder refused; they carry no envelope.
REFUSED = ("beacon-truncated", "beacon-count-mismatch")


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in
                (".front.bin", ".middle.bin", ".data.bin", ".header.bin", ".decoded.json")}
    expected |= {name + suffix for name in REFUSED for suffix in (".front.bin", ".decoded.json")}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native MGR daemon artifact set differs")
    fixtures = {}
    for name, (typ, version, compat) in SHAPES.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                 for part in ("front", "middle", "data", "header")}
        # Beacons carry CEPH_MSG_PRIO_HIGH from their constructor; the
        # wrapper resets every producer to the default priority 127.
        if (len(parts["header"]) != HEADER.size or
                HEADER.unpack(parts["header"])[2:5] != (typ, 127, version) or
                HEADER.unpack(parts["header"])[9] != compat or
                parts["middle"] or parts["data"] or not parts["front"]):
            raise RuntimeError("native MGR daemon envelope differs: " + name)
        fields = json.loads((output / (name + ".decoded.json")).read_bytes())
        fixtures[name] = dict(type=typ, version=version, compat=compat, decoded=fields)
        for part, raw in parts.items():
            fixtures[name][part + "_hex"] = raw.hex()
            fixtures[name][part + "_sha256"] = hashlib.sha256(raw).hexdigest()
    for name in REFUSED:
        fields = json.loads((output / (name + ".decoded.json")).read_bytes())
        if (not isinstance(fields, dict) or fields.keys() != {"native_refused"} or
                fields["native_refused"] is not True):
            raise RuntimeError("native refusal receipt differs: " + name)
        raw = (output / (name + ".front.bin")).read_bytes()
        fixtures[name] = dict(type=0x703, version=11, compat=8, decoded=fields,
                              front_hex=raw.hex(), front_sha256=hashlib.sha256(raw).hexdigest())
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "mgr_daemon_native_encoder", "encoded-mgr-daemon")
    checkout = root / ("ceph-" + COMMIT)
    result.update(source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/messages/MMgrBeacon.h", "src/messages/MMgrMap.h",
                                        "src/messages/MMgrDigest.h", "src/messages/MAuth.h",
                                        "src/messages/MAuthReply.h", "src/messages/PaxosServiceMessage.h",
                                        "src/mon/MgrMap.h", "src/mon/MonCommand.h", "src/auth/Auth.h",
                                        "src/auth/Auth.cc", "src/auth/cephx/CephxProtocol.h",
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
