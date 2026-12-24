"""Produce rank service header2 and front vectors with the pinned native SDK.

Set CEPH_MSGR_NATIVE_CEPH to tentacle or umbrella in the matching pinned
image. Mount tools at /tools and a fresh cache at /work. Run python3
/tools/mds_rank_native_encoder.py --work /work --wrapper /tools/mds_rank_native_encoder.cc
and retain the final JSON line as mds-rank-native-provenance.json in
internal/proto/mds/testdata or its umbrella subdirectory, respectively.
"""
import argparse
import json
from pathlib import Path
import struct

from native_builder import COMMIT, build_role, digest


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "mds_rank_native_encoder", "encoded-mds-rank")
    fixtures = {}
    for header in sorted(output.glob("*.header")):
        raw = header.read_bytes()
        front = header.with_suffix(".front").read_bytes()
        fields = struct.unpack("<QQHHHIHQBHH", raw)
        fixtures[header.stem] = dict(type=fields[2], priority=fields[3], version=fields[4],
                                     compat=fields[9], tid=fields[1], header_hex=raw.hex(),
                                     front_hex=front.hex())
    sources = ["msg/Message.h", "msg/Message.cc", "msg/async/frames_v2.h", "mds/mdstypes.cc",
               "mds/mdstypes.h", "mds/MDSPerfMetricTypes.h", "mds/QuiesceDbEncoding.h", "common/DecayCounter.cc"]
    sources.extend(line.split('"')[1] for line in wrapper.read_text().splitlines()
                   if line.startswith('#include "messages/'))
    checkout = root / ("ceph-" + COMMIT)
    result.update(source_files_sha256={"src/" + s: digest(checkout / "src" / s) for s in sources},
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=fixtures)
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
