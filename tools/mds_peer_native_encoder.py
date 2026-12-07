#!/usr/bin/env python3
"""Development-only MDS daemon-role inter-rank vectors; no product dependency.

Reuse the pinned MPing builder's official Ceph CMake bootstrap unchanged,
then compile a separate wrapper (mds_peer_native_encoder.cc) against that
matching native library. The wrapper produces every message of the MDCache
port (0x2xx) and the Migrator port (0x4xx) and the MMDSMap a rank sends a
peer, with native encoders under the MDS-peer session's features, and
decodes each with a fresh native decoder, re-encodes that decoder's object
to the same front and writes its fields as the decoded JSON. The messages
are header-only classes; the nested types they encode (string_snap_t,
cap_reconnect_t, client_metadata_t, feature_bitset_t, metric_spec_t,
inode_backpointer_t, MDSMap) are compiled into libceph-common from
mds/mdstypes.cc, mds/inode_backtrace.cc and mds/MDSMap.cc, so the wrapper
links ceph-common alone; MMDSCacheRejoin.h's CInode and CDir includes are
compiled but none of their out-of-line members is referenced. Run it in an
owned disposable container of the pinned image, with a writable tools mount
(the bootstrap touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/mds_peer_native_encoder.py --work /work \\
        --wrapper /tools/mds_peer_native_encoder.cc > proof.json

The last stdout line is the proof; internal/mds/testdata keeps it as
mds-peer-native-provenance.json. The bootstrap MPing vectors are not
counted as MDS peer evidence.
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
# name: (type, version, compat, priority, header tid)
SHAPES = {"resolve": (0x200, 1, 1, 127, 0), "resolve-ack": (0x201, 1, 1, 127, 0),
          "cache-rejoin-strong": (0x202, 2, 1, 127, 0), "cache-rejoin-ack": (0x202, 2, 1, 127, 0),
          "discover": (0x203, 1, 1, 127, 77), "discover-reply": (0x204, 2, 2, 127, 77),
          "dir-update": (0x206, 1, 1, 127, 0), "cache-expire": (0x207, 1, 1, 127, 0),
          "dentry-unlink": (0x208, 1, 1, 127, 0), "fragment-notify": (0x209, 2, 1, 127, 91),
          "dentry-link": (0x20c, 1, 1, 127, 0), "find-ino": (0x20d, 1, 1, 127, 0),
          "find-ino-reply": (0x20e, 1, 1, 127, 0), "open-ino": (0x20f, 1, 1, 127, 33),
          "open-ino-reply": (0x210, 1, 1, 127, 33), "snap-update": (0x211, 1, 1, 127, 44),
          "fragment-notify-ack": (0x212, 1, 1, 127, 91),
          "export-dir-discover": (0x449, 1, 1, 127, 101), "export-dir-discover-ack": (0x450, 1, 1, 127, 101),
          "export-dir-cancel": (0x451, 1, 1, 127, 101), "export-dir-prep": (0x452, 1, 1, 127, 101),
          "export-dir-prep-ack": (0x453, 1, 1, 127, 101), "export-dir": (0x456, 1, 1, 127, 101),
          "export-dir-ack": (0x457, 1, 1, 127, 101), "export-dir-notify": (0x458, 1, 1, 127, 101),
          "export-dir-notify-ack": (0x459, 1, 1, 127, 101), "export-dir-finish": (0x460, 1, 1, 127, 101),
          "export-caps": (0x470, 2, 1, 127, 0), "export-caps-ack": (0x471, 1, 1, 127, 0),
          "gather-caps": (0x472, 1, 1, 127, 0), "mdsmap-peer": (21, 2, 1, 127, 0)}


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in
                (".front.bin", ".middle.bin", ".data.bin", ".header.bin", ".decoded.json")}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native MDS peer artifact set differs")
    fixtures = {}
    for name, (typ, version, compat, priority, tid) in SHAPES.items():
        parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                 for part in ("front", "middle", "data", "header")}
        fields = HEADER.unpack(parts["header"]) if len(parts["header"]) == HEADER.size else None
        if (fields is None or fields[1] != tid or fields[2:5] != (typ, priority, version) or fields[9] != compat or
                parts["middle"] or parts["data"] or not parts["front"]):
            raise RuntimeError("native MDS peer message envelope differs: " + name)
        decoded = json.loads((output / (name + ".decoded.json")).read_bytes())
        if name != "mdsmap-peer" and decoded.get("TID") != tid:
            raise RuntimeError("native MDS peer decoded TID differs: " + name)
        fixtures[name] = dict(type=typ, version=version, compat=compat, priority=priority, tid=tid, decoded=decoded)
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
    target = "mds_peer_native_encoder"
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
    command(["cmake", "-S", str(checkout), "-B", str(builddir)], root, "mds-peer-cmake", env)
    command(["cmake", "--build", str(builddir), "--target", target, "-j2"], root, "mds-peer-compile", env)
    binary = builddir / "bin" / target
    loader = command(["ldd", str(binary)], root, "mds-peer-loader", env)
    if "libceph-common.so.2 => " + str(builddir / "lib") + "/" not in loader:
        raise RuntimeError("MDS peer wrapper loaded a foreign native library")
    output = root / "encoded-mds-peer"
    if output.exists():
        raise RuntimeError("use a fresh output directory; stale vectors must not be reused")
    command([str(binary), str(output)], root, "mds-peer-encode-decode", env)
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
                                       ("src/messages/MMDSResolve.h", "src/messages/MMDSResolveAck.h",
                                        "src/messages/MMDSCacheRejoin.h", "src/messages/MDiscover.h",
                                        "src/messages/MDiscoverReply.h", "src/messages/MDirUpdate.h",
                                        "src/messages/MCacheExpire.h", "src/messages/MDentryUnlink.h",
                                        "src/messages/MDentryLink.h", "src/messages/MMDSFragmentNotify.h",
                                        "src/messages/MMDSFragmentNotifyAck.h", "src/messages/MMDSFindIno.h",
                                        "src/messages/MMDSFindInoReply.h", "src/messages/MMDSOpenIno.h",
                                        "src/messages/MMDSOpenInoReply.h", "src/messages/MMDSSnapUpdate.h",
                                        "src/messages/MExportDirDiscover.h", "src/messages/MExportDirDiscoverAck.h",
                                        "src/messages/MExportDirCancel.h", "src/messages/MExportDirPrep.h",
                                        "src/messages/MExportDirPrepAck.h", "src/messages/MExportDir.h",
                                        "src/messages/MExportDirAck.h", "src/messages/MExportDirNotify.h",
                                        "src/messages/MExportDirNotifyAck.h", "src/messages/MExportDirFinish.h",
                                        "src/messages/MExportCaps.h", "src/messages/MExportCapsAck.h",
                                        "src/messages/MGatherCaps.h", "src/messages/MMDSMap.h",
                                        "src/messages/MMDSOp.h", "src/mds/mdstypes.h", "src/mds/mdstypes.cc",
                                        "src/mds/inode_backtrace.cc", "src/mds/MDSMap.h", "src/mds/MDSMap.cc",
                                        "src/include/filepath.h", "src/include/frag.h", "src/msg/msg_types.h",
                                        "src/msg/Message.cc", "src/msg/async/frames_v2.h", "src/mds/MDSRank.cc")},
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
