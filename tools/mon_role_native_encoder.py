#!/usr/bin/env python3
"""Development-only MON-role vectors; no product dependency.

Reuse the pinned MPing builder's official Ceph CMake bootstrap unchanged,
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
(indented) as mon-role-native-provenance.json. The bootstrap MPing vectors
are not counted as MON-role evidence.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys

from mon_ping_native_encoder import COMMIT, IMAGE, command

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
    if not Path("/.dockerenv").is_file():
        raise RuntimeError("native build requires an owned disposable Docker container")
    root.mkdir(parents=True, exist_ok=True)
    tools = Path(__file__).resolve().parent
    bootstrap = subprocess.run(
        [sys.executable, str(tools / "mon_ping_native_encoder.py"), "--build-native",
         "--work", str(root), "--wrapper", str(tools / "mon_ping_native_encoder.cc")],
        text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=3600)
    (root / "bootstrap.log").write_text(bootstrap.stdout)
    if bootstrap.returncode:
        raise RuntimeError("pinned bootstrap failed; see bootstrap.log")
    proof = json.loads(bootstrap.stdout.splitlines()[-1])
    if proof["ceph_commit"] != COMMIT or proof["image"] != IMAGE:
        raise RuntimeError("pinned bootstrap identity differs")
    checkout, builddir = root / ("ceph-" + COMMIT), root / "build"
    target = "mon_role_native_encoder"
    local_wrapper = root / (target + ".cc")
    local_wrapper.write_bytes(wrapper.read_bytes())
    # The native CephX service side (CephxServiceHandler, AuthServiceHandler)
    # is part of the MON library, not ceph-common; the wrapper compiles those
    # two unchanged sources itself.
    cmake = checkout / "src/CMakeLists.txt"
    kept = [line for line in cmake.read_text().splitlines() if target not in line]
    kept += ['add_executable(' + target + ' "' + str(local_wrapper) + '"',
             '  ${CMAKE_SOURCE_DIR}/src/auth/cephx/CephxServiceHandler.cc # ' + target,
             '  ${CMAKE_SOURCE_DIR}/src/auth/AuthServiceHandler.cc) # ' + target,
             'target_link_libraries(' + target + ' PRIVATE ceph-common ${ceph_common_deps})',
             'target_compile_features(' + target + ' PRIVATE cxx_std_20)']
    cmake.write_text("\n".join(kept) + "\n")
    env = dict(os.environ)
    env["PATH"] = "/opt/rh/gcc-toolset-14/root/usr/bin:" + env["PATH"]
    env["LD_LIBRARY_PATH"] = str(builddir / "lib") + ":/opt/rh/gcc-toolset-14/root/usr/lib64"
    command(["cmake", "-S", str(checkout), "-B", str(builddir)], root, "mon-role-cmake", env)
    command(["cmake", "--build", str(builddir), "--target", target, "-j4"], root, "mon-role-compile", env)
    binary = builddir / "bin" / target
    loader = command(["ldd", str(binary)], root, "mon-role-loader", env)
    if "libceph-common.so.2 => " + str(builddir / "lib") + "/" not in loader:
        raise RuntimeError("MON-role wrapper loaded a foreign native library")
    output = root / "encoded-mon-role"
    if output.exists():
        raise RuntimeError("use a fresh output directory; stale vectors must not be reused")
    command([str(binary), str(output), str(oracle)], root, "mon-role-encode-verify", env)
    result = {key: proof[key] for key in
              ("ceph_commit", "image", "source_archive_url", "source_archive_sha256",
               "pinned_submodules", "header_proof_scope", "offline_transport_inputs")}
    digest = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
    result.update(build_architecture=platform.machine(),
                  generated_config_sha256=digest(builddir / "include/acconfig.h"),
                  native_library_sha256=digest(builddir / "lib/libceph-common.so.2"),
                  binary_sha256=digest(binary), wrapper_sha256=digest(wrapper),
                  build_driver_sha256=digest(Path(__file__)), oracle_sha256=digest(oracle),
                  bootstrap_sources_sha256={name: digest(tools / name) for name in
                                            ("mon_ping_native_encoder.py", "mon_ping_native_encoder.cc")},
                  source_files_sha256={path: digest(checkout / path) for path in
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
