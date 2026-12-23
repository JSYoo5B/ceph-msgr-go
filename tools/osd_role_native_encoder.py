#!/usr/bin/env python3
"""Development-only OSD-role vectors; no product dependency.

Use the shared builder for the pinned Ceph CMake configuration,
then compile a separate wrapper (osd_role_native_encoder.cc) against that
matching native library. The wrapper produces the messages of an OSD's MON
and heartbeat sessions with native encoders, checks each with a fresh native
decoder, records native refusals of malformed pings, and runs the native
service side of the CephX authorizer exchange for the OSD service. Run it in
an owned disposable container of the pinned image, with a writable tools
mount (the bootstrap touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/osd_role_native_encoder.py --work /work \\
        --wrapper /tools/osd_role_native_encoder.cc > proof.json

The last stdout line is the proof; internal/msgr/testdata keeps it as
osd-role-native-provenance.json.
"""
import argparse
import hashlib
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest
from native_features import receipt_mask

HEADER = struct.Struct("<QQHHHIHQBHH")
# name: (type, version, compat)
SHAPES = {"boot": (71, 7, 7), "alive": (73, 1, 1), "failure": (72, 4, 4), "failure-alive": (72, 4, 4),
          "mark-me-down": (74, 4, 3), "mark-me-down-dead": (74, 4, 3), "mark-me-dead": (123, 1, 1),
          "full": (75, 1, 1), "beacon": (79, 3, 1), "pg-temp": (78, 2, 1), "pg-created": (116, 1, 1),
          "pg-ready-to-merge": (122, 1, 1), "get-purged-snaps": (76, 1, 1), "subscribe": (15, 3, 1),
          "purged-snaps-reply": (77, 1, 1), "pg-create2": (120, 2, 1), "scrub2": (121, 1, 1),
          "scrub2-plain": (121, 1, 1), "scrub2-deep": (121, 1, 1),
          "force-recovery-set": (151, 2, 2), "force-backfill": (151, 2, 2), "force-backfill-cancel": (151, 2, 2),
          "force-recovery": (151, 2, 2), "force-recovery-v1": (151, 1, 1),
          "ping-padded": (70, 5, 4), "ping-plain": (70, 5, 4), "ping-reply": (70, 5, 4), "you-died": (70, 5, 4)}
REFUSED = ("ping-truncated", "ping-padding-over")
STRUCTURES = ("boot.superblock", "pg-create2.history", "pg-create2.past_intervals")
EXCHANGES = ("exchange-aes256k", "exchange-aes")


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in (".front.bin", ".header.bin")}
    expected |= {name + suffix for name in REFUSED for suffix in (".front.bin", ".refused")}
    expected |= {name + ".bin" for name in STRUCTURES} | {name + ".json" for name in EXCHANGES}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native OSD-role artifact set differs")
    fixtures = {}
    for name, (typ, version, compat) in SHAPES.items():
        front = (output / (name + ".front.bin")).read_bytes()
        header = (output / (name + ".header.bin")).read_bytes()
        fields = HEADER.unpack(header) if len(header) == HEADER.size else None
        if fields is None or fields[2:5] != (typ, 127, version) or fields[9] != compat or not front:
            raise RuntimeError("native OSD-role message envelope differs: " + name)
        fixtures[name] = dict(type=typ, version=version, compat=compat, front_hex=front.hex(), header_hex=header.hex(),
                              front_sha256=hashlib.sha256(front).hexdigest())
    for name in REFUSED:
        front = (output / (name + ".front.bin")).read_bytes()
        fixtures[name] = dict(type=70, native_refused=True, front_hex=front.hex())
    for name in STRUCTURES:
        fixtures[name] = dict(structure_hex=(output / (name + ".bin")).read_bytes().hex())
    for name in EXCHANGES:
        fixtures[name] = json.loads((output / (name + ".json")).read_bytes())
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "osd_role_native_encoder", "encoded-osd-role")
    checkout = root / ("ceph-" + COMMIT)
    result.update(source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/messages/MOSDBoot.h", "src/messages/MOSDAlive.h",
                                        "src/messages/MOSDFailure.h", "src/messages/MOSDMarkMeDown.h",
                                        "src/messages/MOSDMarkMeDead.h", "src/messages/MOSDFull.h",
                                        "src/messages/MOSDBeacon.h", "src/messages/MOSDPGTemp.h",
                                        "src/messages/MOSDPGCreated.h", "src/messages/MOSDPGReadyToMerge.h",
                                        "src/messages/MMonGetPurgedSnaps.h", "src/messages/MMonGetPurgedSnapsReply.h",
                                        "src/messages/MMonSubscribe.h", "src/messages/MOSDPGCreate2.h",
                                        "src/messages/MOSDScrub2.h", "src/messages/MOSDForceRecovery.h",
                                        "src/messages/MOSDPing.h", "src/messages/PaxosServiceMessage.h",
                                        "src/osd/osd_types.h", "src/osd/osd_types.cc", "src/include/encoding.h",
                                        "src/auth/cephx/CephxProtocol.cc", "src/msg/Message.cc",
                                        "src/msg/async/frames_v2.h")},
                  osd_mon_session_features=receipt_mask("OSDMonFeatures"),
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  native_verifier_checked=True, matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
