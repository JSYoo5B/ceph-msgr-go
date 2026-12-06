#!/usr/bin/env python3
"""Development-only client-traffic vectors for an accepting MDS; no product dependency.

Reuse the pinned MPing builder's official Ceph CMake bootstrap unchanged,
then compile a separate wrapper (mds_server_native_encoder.cc) against that
matching native library. The wrapper produces, with native encoders and the
session features a stock client and MDS negotiate, the client-traffic
messages the CLIENT-side vectors do not already cover: MClientRequest with
request head versions 1 and 2, MClientReconnect 3, MClientReclaim RESET and
FINISH and MClientMetrics as a stock client sends them, and MClientCaps
without MDS_INLINE_DATA and MClientReclaimReply as a stock MDS sends them.
Each is checked with a
fresh native decoder. Run it in an owned disposable container of the pinned
image, with a writable tools mount (the bootstrap touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/mds_server_native_encoder.py --work /work \\
        --wrapper /tools/mds_server_native_encoder.cc > proof.json

The last stdout line is the proof; internal/mds/testdata keeps it as
mds-server-native-provenance.json. The bootstrap MPing vectors are not
counted as client-traffic evidence.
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
# name: (type, version, compat, priority, tid, segments present besides front)
SHAPES = {
    "request-head-v1": (24, 6, 1, 127, 0x51, ()),
    "request-head-v2": (24, 6, 1, 127, 0x52, ("data",)),
    "reconnect-v3": (23, 3, 3, 127, 0, ("data",)),
    "reclaim-reset": (27, 1, 1, 127, 0, ()),
    "reclaim-finish": (27, 1, 1, 127, 0, ()),
    "metrics": (29, 1, 1, 195, 0, ()),
    "caps-grant-no-inline": (0x310, 12, 1, 127, 0, ()),
    "reclaim-reply": (28, 1, 1, 127, 0, ()),
}
PARTS = ("front", "middle", "data", "header")


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in
                (".front.bin", ".middle.bin", ".data.bin", ".header.bin", ".decoded.json", ".features.txt")}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native client-traffic artifact set differs")
    fixtures = {}
    for name, (typ, version, compat, priority, tid, segments) in SHAPES.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes() for part in PARTS}
        fields = HEADER.unpack(parts["header"]) if len(parts["header"]) == HEADER.size else None
        front_ok = bool(parts["front"]) != (name == "reconnect-v3")
        if (fields is None or fields[0] != 1 or fields[1] != tid or fields[2:5] != (typ, priority, version) or
                fields[7] != 3 or fields[9] != compat or not front_ok or
                bool(parts["middle"]) != ("middle" in segments) or bool(parts["data"]) != ("data" in segments)):
            raise RuntimeError("native client-traffic message envelope differs: " + name)
        features = (output / (name + ".features.txt")).read_text().strip()
        if not features.isdigit():
            raise RuntimeError("native client-traffic features differ: " + name)
        decoded = json.loads((output / (name + ".decoded.json")).read_bytes())
        fixtures[name] = dict(type=typ, version=version, compat=compat, priority=priority, tid=tid,
                              features=int(features), decoded=decoded)
        for part, raw in parts.items():
            fixtures[name][part + "_hex"] = raw.hex()
            fixtures[name][part + "_sha256"] = hashlib.sha256(raw).hexdigest()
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
    target = "mds_server_native_encoder"
    local_wrapper = root / (target + ".cc")
    local_wrapper.write_bytes(wrapper.read_bytes())
    cmake = checkout / "src/CMakeLists.txt"
    if "add_executable(" + target not in cmake.read_text():
        with cmake.open("a") as out:
            out.write('\nadd_executable(' + target + ' "' + str(local_wrapper) + '")\n'
                      'target_link_libraries(' + target + ' PRIVATE ceph-common ${ceph_common_deps})\n'
                      'target_compile_features(' + target + ' PRIVATE cxx_std_20)\n')
    env = dict(os.environ)
    env["PATH"] = "/opt/rh/gcc-toolset-14/root/usr/bin:" + env["PATH"]
    env["LD_LIBRARY_PATH"] = str(builddir / "lib") + ":/opt/rh/gcc-toolset-14/root/usr/lib64"
    command(["cmake", "-S", str(checkout), "-B", str(builddir)], root, "mds-server-cmake", env)
    command(["cmake", "--build", str(builddir), "--target", target, "-j4"], root, "mds-server-compile", env)
    binary = builddir / "bin" / target
    loader = command(["ldd", str(binary)], root, "mds-server-loader", env)
    if "libceph-common.so.2 => " + str(builddir / "lib") + "/" not in loader:
        raise RuntimeError("client-traffic wrapper loaded a foreign native library")
    output = root / "encoded-mds-server"
    if output.exists():
        raise RuntimeError("use a fresh output directory; stale vectors must not be reused")
    command([str(binary), str(output)], root, "mds-server-encode-decode", env)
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
                  source_files_sha256={path: digest(checkout / path) for path in
                                       ("src/messages/MClientRequest.h", "src/messages/MClientReconnect.h",
                                        "src/messages/MClientReclaim.h", "src/messages/MClientReclaimReply.h",
                                        "src/messages/MClientMetrics.h", "src/messages/MClientCaps.h",
                                        "src/include/cephfs/metrics/Types.h",
                                        "src/include/ceph_fs.h", "src/mds/mdstypes.cc",
                                        "src/msg/msg_types.h", "src/msg/Message.cc", "src/msg/async/frames_v2.h")},
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
