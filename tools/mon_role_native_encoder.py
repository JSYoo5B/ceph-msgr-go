#!/usr/bin/env python3
"""Development-only MON-role vectors; no product dependency.

Use the shared builder for the pinned Ceph CMake configuration,
then compile a separate wrapper (mon_role_native_encoder.cc) against that
matching native library. The wrapper drives native Ceph code against the Go
oracle, a linux/amd64 test binary of internal/cephx built outside the
checkout (CGO_ENABLED=0 go test -c), started with TestMonRoleNativeOracle on
two FIFOs: native and Go-built MON-peer authorizers, the Go MON-to-MGR
authorizer, AUTH_MODE_MON with a native CephxClientHandler, refusals of
native code with the Go answer to the same input, and natively assembled
lossless-session frames. Run it in an owned disposable container of the
pinned image, with a writable tools mount (the bootstrap touches its
wrapper):

    docker run --rm -v <cache>:/work -v <tools>:/tools -v <dir>:/oracle <image> \\
        python3 /tools/mon_role_native_encoder.py --work /work \\
        --wrapper /tools/mon_role_native_encoder.cc --oracle /oracle/cephx.test

The last stdout line is the proof; internal/cephx/testdata keeps it
(indented) as mon-role-native-provenance.json.
"""
import argparse
import json
from pathlib import Path

from native_builder import COMMIT, build_role, digest

EXCHANGES = {
    "native-peer-authorizer-aes256k-secure": "reply verified",
    "native-peer-authorizer-aes256k-crc": "reply verified",
    "native-peer-authorizer-aes-secure": "reply verified",
    "native-peer-authorizer-aes-crc": "reply verified",
    "go-peer-authorizer-aes256k-secure": "secret matches",
    "go-peer-authorizer-aes256k-crc": "secret matches",
    "go-peer-authorizer-aes-secure": "secret matches",
    "go-peer-authorizer-aes-crc": "secret matches",
    "go-mgr-authorizer-aes256k": "secret matches",
    "go-mgr-authorizer-aes": "secret matches",
    "auth-mode-mon-aes256k": "rotating opened",
    "auth-mode-mon-aes": "rotating opened",
}
REFUSALS = ("wrong-mon-key-aes256k", "wrong-mon-key-aes", "all-ones-osd-aes256k", "caps-encoding-aes256k",
            "truncated-authorizer", "unknown-entity-aes256k", "truncated-request")
FRAMES = ("client_ident", "server_ident", "reconnect", "reconnect_ok", "retry", "retry_global", "wait",
          "reset_full", "reset_partial")


def collect(output):
    if {path.name for path in output.iterdir()} != {"mon-role.json"}:
        raise RuntimeError("native MON-role artifact set differs")
    data = json.loads((output / "mon-role.json").read_bytes())
    if sorted(data) != ["exchanges", "frames", "refusals"]:
        raise RuntimeError("native MON-role fixture sections differ")
    if sorted(data["exchanges"]) != sorted(EXCHANGES):
        raise RuntimeError("native exchange set differs")
    for name, verdict in EXCHANGES.items():
        steps = data["exchanges"][name]
        if not steps or steps[-1]["native"] != verdict or any(not s["answer"].startswith("ok") for s in steps):
            raise RuntimeError("native exchange differs: " + name)
    if sorted(data["refusals"]) != sorted(REFUSALS):
        raise RuntimeError("native refusal set differs")
    for name, steps in data["refusals"].items():
        if not steps or not steps[-1]["native"].startswith("refused") or not steps[-1]["answer"].startswith("err"):
            raise RuntimeError("native refusal differs: " + name)
    if sorted(data["frames"]) != sorted(FRAMES):
        raise RuntimeError("native frame set differs")
    return data


def build(root, wrapper, oracle):
    # The two service handlers belong to the MON library, outside ceph-common.
    result, output = build_role(root, wrapper, __file__, "mon_role_native_encoder", "encoded-mon-role", oracle,
                                sources=("src/auth/cephx/CephxServiceHandler.cc", "src/auth/AuthServiceHandler.cc"))
    checkout = root / ("ceph-" + COMMIT)
    result["oracle_sha256"] = digest(oracle)
    result.update(source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/auth/cephx/CephxProtocol.h", "src/auth/cephx/CephxProtocol.cc",
                                        "src/auth/cephx/CephxClientHandler.cc",
                                        "src/auth/cephx/CephxServiceHandler.cc", "src/auth/AuthServiceHandler.cc",
                                        "src/auth/cephx/CephxKeyServer.cc", "src/mon/Monitor.cc",
                                        "src/msg/async/frames_v2.h", "src/msg/async/frames_v2.cc")},
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    parser.add_argument("--oracle", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve(), args.oracle.resolve())
