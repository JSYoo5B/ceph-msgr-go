#!/usr/bin/env python3
"""Development-only OSD-role peer-traffic vectors; no product dependency.

Reuse the pinned MPing builder's official Ceph CMake bootstrap unchanged,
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
osd-role-peer-native-provenance.json. The bootstrap MPing vectors are not
counted as OSD-role evidence.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import struct
import subprocess
import sys

from mon_ping_native_encoder import COMMIT, IMAGE, command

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
    if not Path("/.dockerenv").is_file():
        raise RuntimeError("native build requires an owned disposable Docker container")
    root.mkdir(parents=True, exist_ok=True)
    tools = Path(__file__).resolve().parent
    # Keep prior producer hashes and receipts valid by leaving the bootstrap
    # implementation unchanged. It verifies source, architecture and loader.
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
    # Use a stable, owned wrapper path and only append the independent target.
    local_wrapper = root / (TARGET + ".cc")
    local_wrapper.write_bytes(wrapper.read_bytes())
    cmake = checkout / "src/CMakeLists.txt"
    if "add_executable(" + TARGET not in cmake.read_text():
        with cmake.open("a") as out:
            out.write('\nadd_executable(' + TARGET + ' "' + str(local_wrapper) + '")\n'
                      'target_link_libraries(' + TARGET + ' PRIVATE ceph-common ${ceph_common_deps})\n'
                      'target_compile_features(' + TARGET + ' PRIVATE cxx_std_20)\n')
    env = dict(os.environ)
    env["PATH"] = "/opt/rh/gcc-toolset-14/root/usr/bin:" + env["PATH"]
    env["LD_LIBRARY_PATH"] = str(builddir / "lib") + ":/opt/rh/gcc-toolset-14/root/usr/lib64"
    command(["cmake", "-S", str(checkout), "-B", str(builddir)], root, "osd-role-peer-cmake", env)
    command(["cmake", "--build", str(builddir), "--target", TARGET, "-j8"], root, "osd-role-peer-compile", env)
    binary = builddir / "bin" / TARGET
    loader = command(["ldd", str(binary)], root, "osd-role-peer-loader", env)
    if "libceph-common.so.2 => " + str(builddir / "lib") + "/" not in loader:
        raise RuntimeError("OSD-role peer wrapper loaded a foreign native library")
    output = root / "encoded-osd-role-peer"
    if output.exists():
        raise RuntimeError("use a fresh output directory; stale vectors must not be reused")
    command([str(binary), str(output)], root, "osd-role-peer-encode-decode", env)
    result = {key: proof[key] for key in
              ("ceph_commit", "image", "source_archive_url", "source_archive_sha256",
               "pinned_submodules", "header_proof_scope", "offline_transport_inputs")}
    digest = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
    result.update(build_architecture=platform.machine(),
                  generated_config_sha256=digest(builddir / "include/acconfig.h"),
                  native_library_sha256=digest(builddir / "lib/libceph-common.so.2"),
                  binary_sha256=digest(binary), wrapper_sha256=digest(wrapper),
                  build_driver_sha256=digest(Path(__file__)),
                  bootstrap_sources_sha256={name: digest(tools / name) for name in
                                            ("mon_ping_native_encoder.py", "mon_ping_native_encoder.cc")},
                  source_files_sha256={path: digest(checkout / path) for path in SOURCES},
                  osd_public_session_features="0x2f06040010a0bb36",
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
