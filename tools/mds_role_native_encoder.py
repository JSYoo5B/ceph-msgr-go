#!/usr/bin/env python3
"""Development-only MDS daemon-role control vectors; no product dependency.

Reuse the pinned MPing builder's official Ceph CMake bootstrap unchanged,
then compile a separate wrapper (mds_role_native_encoder.cc) against that
matching native library. The wrapper produces the MON control messages of
the MDS daemon role, those an MDS sends (MMDSBeacon in the boot and standby
states, MMDSLoadTargets, MRemoveSnaps) and those a MON answers with
(MMDSBeacon, MRemoveSnaps, the null MMDSMap and a standby's own null
MMDSMap), with native encoders, and checks each with a fresh native
decoder. Run it in an owned disposable container of the pinned image, with
a writable tools mount (the bootstrap touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/mds_role_native_encoder.py --work /work \\
        --wrapper /tools/mds_role_native_encoder.cc > proof.json

The last stdout line is the proof; internal/mds/testdata keeps it as
mds-role-native-provenance.json. The bootstrap MPing vectors are not
counted as MDS role evidence.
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
# name: (type, version, compat, priority)
SHAPES = {"beacon-boot": (100, 8, 6, 196), "beacon-standby": (100, 8, 6, 196), "beacon-reply": (100, 8, 6, 196),
          "load-targets": (0x20a, 1, 1, 127), "remove-snaps": (90, 1, 1, 127), "remove-snaps-reply": (90, 1, 1, 127),
          "mdsmap-null": (21, 2, 1, 127), "mdsmap-standby": (21, 2, 1, 127)}


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in
                (".front.bin", ".middle.bin", ".data.bin", ".header.bin", ".decoded.json")}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native MDS role artifact set differs")
    fixtures = {}
    for name, (typ, version, compat, priority) in SHAPES.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                 for part in ("front", "middle", "data", "header")}
        fields = HEADER.unpack(parts["header"]) if len(parts["header"]) == HEADER.size else None
        if (fields is None or fields[1] != 0 or fields[2:5] != (typ, priority, version) or fields[9] != compat or
                parts["middle"] or parts["data"] or not parts["front"]):
            raise RuntimeError("native MDS role message envelope differs: " + name)
        decoded = json.loads((output / (name + ".decoded.json")).read_bytes())
        fixtures[name] = dict(type=typ, version=version, compat=compat, priority=priority, decoded=decoded)
        for part, raw in parts.items():
            fixtures[name][part + "_hex"] = raw.hex()
            fixtures[name][part + "_sha256"] = hashlib.sha256(raw).hexdigest()
    if fixtures["remove-snaps"]["front_hex"] != fixtures["remove-snaps-reply"]["front_hex"]:
        raise RuntimeError("native MRemoveSnaps reply differs from its request")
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
    target = "mds_role_native_encoder"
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
    command(["cmake", "-S", str(checkout), "-B", str(builddir)], root, "mds-role-cmake", env)
    command(["cmake", "--build", str(builddir), "--target", target, "-j2"], root, "mds-role-compile", env)
    binary = builddir / "bin" / target
    loader = command(["ldd", str(binary)], root, "mds-role-loader", env)
    if "libceph-common.so.2 => " + str(builddir / "lib") + "/" not in loader:
        raise RuntimeError("MDS role wrapper loaded a foreign native library")
    output = root / "encoded-mds-role"
    if output.exists():
        raise RuntimeError("use a fresh output directory; stale vectors must not be reused")
    command([str(binary), str(output)], root, "mds-role-encode-decode", env)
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
                                       ("src/messages/MMDSBeacon.h", "src/messages/MMDSLoadTargets.h",
                                        "src/messages/MMDSMap.h", "src/messages/MRemoveSnaps.h",
                                        "src/messages/PaxosServiceMessage.h", "src/mds/MDSMap.h", "src/mds/MDSMap.cc",
                                        "src/mon/MDSMonitor.cc", "src/mon/OSDMonitor.cc",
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
