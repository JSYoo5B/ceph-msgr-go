#!/usr/bin/env python3
"""Development-only MGR acceptor vectors; no product dependency.

Use the shared builder for the pinned Ceph CMake configuration,
then compile a separate wrapper (mgr_acceptor_native_encoder.cc) against that
matching native library. The wrapper runs the native service side of the
CephX authorizer exchange (cephx_verify_authorizer) against a native
authorizer, records native refusals, plaintext and aes encodings of the
service-side structures, and assembles the acceptor's msgr2.1 control frames
natively, plus the WAIT frame the client session refuses. Run it in an owned disposable container of the pinned image, with
a writable tools mount (the bootstrap touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/mgr_acceptor_native_encoder.py --work /work \\
        --wrapper /tools/mgr_acceptor_native_encoder.cc > proof.json

The last stdout line is the proof; internal/cephx/testdata keeps it as
mgr-acceptor-native-provenance.json.
"""
import argparse
import json
from pathlib import Path

from native_builder import COMMIT, build_role, digest

EXCHANGES = ("exchange-aes256k", "exchange-aes")
REFUSALS = ("service_osd", "unknown_secret", "all_ones_secret", "global_id", "ticket_byte", "authorize_byte")
PLAINTEXTS = ("challenge_plain", "challenge_aes", "reply_v1_plain", "reply_v1_aes", "reply_v2_plain",
              "reply_v2_aes", "authorize_plain", "ticket_info_caps_plain", "ticket_info_allow_all_plain")
FRAMES = ("hello", "auth_reply_more", "auth_done", "auth_bad_method", "ident_missing_features",
          "server_ident", "session_reset", "compression_done", "wait")


def collect(output):
    expected = {name + ".json" for name in EXCHANGES} | {"plaintexts.json", "frames.json"}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native MGR acceptor artifact set differs")
    fixtures = {}
    for name in EXCHANGES:
        data = json.loads((output / (name + ".json")).read_bytes())
        if sorted(data["refusals"]) != sorted(REFUSALS):
            raise RuntimeError("native refusal set differs: " + name)
        for case, result in data["refusals"].items():
            if result["accepted"] or result["challenged"]:
                raise RuntimeError("native verifier admitted an altered authorizer: " + name + " " + case)
        for mode, length in (("secure", 64), ("crc", 0)):
            if data[mode]["replay_accepted"] or len(bytes.fromhex(data[mode]["connection_secret"])) != length:
                raise RuntimeError("native exchange differs: " + name + " " + mode)
        fixtures[name] = data
    for name, keys in (("plaintexts", PLAINTEXTS), ("frames", FRAMES)):
        data = json.loads((output / (name + ".json")).read_bytes())
        if sorted(data) != sorted(keys):
            raise RuntimeError("native " + name + " set differs")
        fixtures[name] = data
    return fixtures


def build(root, wrapper):
    result, output = build_role(root, wrapper, __file__, "mgr_acceptor_native_encoder", "encoded-mgr-acceptor")
    checkout = root / ("ceph-" + COMMIT)
    result.update(source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/auth/cephx/CephxProtocol.h", "src/auth/cephx/CephxProtocol.cc",
                                        "src/auth/Auth.h", "src/auth/Auth.cc", "src/common/entity_name.cc",
                                        "src/msg/async/frames_v2.h", "src/msg/async/frames_v2.cc")},
                  native_verifier_checked=True, matching_native_loader_verified=True,
                  fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
