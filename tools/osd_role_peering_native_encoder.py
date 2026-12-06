#!/usr/bin/env python3
"""Development-only OSD-role peering and replication vectors; no product dependency.

Reuse the pinned MPing builder's official Ceph CMake bootstrap unchanged,
then compile a separate wrapper (osd_role_peering_native_encoder.cc) against
that matching native library. The wrapper produces the messages of an
OSD's cluster session (peering, replication and erasure-coded
sub-operations) with native encoders, checks each with a fresh native
decoder, and writes the nested structures the Go side carries raw. Run it
in an owned disposable container of the pinned image, with a writable tools
mount (the bootstrap touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/osd_role_peering_native_encoder.py --work /work \\
        --wrapper /tools/osd_role_peering_native_encoder.cc > proof.json

The last stdout line is the proof; internal/msgr/testdata keeps it as
osd-role-peering-native-provenance.json. The bootstrap MPing vectors are not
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
HIGH, DEFAULT = 196, 127
# name: (type, version, compat, header tid, priority, middle segment, data segment)
SHAPES = {
    "notify2": (130, 1, 1, 0, HIGH, False, False),
    "query2-info": (131, 1, 1, 0, HIGH, False, False),
    "query2-log": (131, 1, 1, 0, HIGH, False, False),
    "info2": (132, 1, 1, 0, HIGH, False, False),
    "info2-lease": (132, 1, 1, 0, HIGH, False, False),
    "info2-lease-ack": (132, 1, 1, 0, HIGH, False, False),
    "info2-both": (132, 1, 1, 0, HIGH, False, False),
    "log": (83, 6, 6, 0, HIGH, False, False),
    "log-lease": (83, 6, 6, 0, HIGH, False, False),
    "trim": (86, 2, 2, 0, DEFAULT, False, False),
    "lease": (133, 1, 1, 0, DEFAULT, False, False),
    "lease-ack": (134, 1, 1, 0, DEFAULT, False, False),
    "remove": (84, 3, 3, 0, DEFAULT, False, False),
    "repop-middle": (112, 3, 1, 0x7788, DEFAULT, True, True),
    "repop-data": (112, 3, 1, 0x7788, DEFAULT, False, True),
    "repop-trace": (112, 3, 1, 0x7788, DEFAULT, False, True),
    "repop-reply": (113, 2, 1, 0x99aa, HIGH, False, False),
    "repop-reply-trace": (113, 2, 1, 0x99aa, HIGH, False, False),
    "pct": (136, 1, 1, 0, DEFAULT, False, False),
    "update-log-missing": (114, 3, 1, 0, DEFAULT, False, False),
    "update-log-missing-reply": (115, 3, 1, 0, HIGH, False, False),
    "ec-write": (108, 2, 1, 0, DEFAULT, False, True),
    "ec-write-v4": (108, 2, 1, 0, DEFAULT, False, False),
    "ec-write-trace": (108, 2, 1, 0, DEFAULT, False, True),
    "ec-write-reply": (109, 2, 1, 0, HIGH, False, False),
    "ec-write-reply-trace": (109, 2, 1, 0, HIGH, False, False),
    "ec-read": (110, 4, 1, 0, DEFAULT, False, False),
    "ec-read-trace": (110, 4, 1, 0, DEFAULT, False, False),
    "ec-read-reply": (111, 2, 1, 0, DEFAULT, False, True),
    "ec-read-reply-v1": (111, 2, 1, 0, DEFAULT, False, False),
    "ec-read-reply-trace": (111, 2, 1, 0, DEFAULT, False, True),
}
STRUCTURES = ("info-ec", "info-rep", "history", "past-intervals", "log.log", "log.missing",
              "repop.logbl", "repop.pg-stats", "repop.new-temp", "repop.no-temp", "repop.hit-set",
              "update-log-missing.entry0", "update-log-missing.entry1", "ec-write.op", "ec-write-v4.op",
              "ec-read.op", "ec-read-reply.op", "ec-read-reply-v1.op")
TARGET = "osd_role_peering_native_encoder"
SOURCES = ("src/messages/MOSDPGNotify2.h", "src/messages/MOSDPGQuery2.h", "src/messages/MOSDPGInfo2.h",
           "src/messages/MOSDPGLog.h", "src/messages/MOSDPGTrim.h", "src/messages/MOSDPGLease.h",
           "src/messages/MOSDPGLeaseAck.h", "src/messages/MOSDPGRemove.h", "src/messages/MOSDRepOp.h",
           "src/messages/MOSDRepOpReply.h", "src/messages/MOSDPGPCT.h", "src/messages/MOSDPGUpdateLogMissing.h",
           "src/messages/MOSDPGUpdateLogMissingReply.h", "src/messages/MOSDECSubOpWrite.h",
           "src/messages/MOSDECSubOpWriteReply.h", "src/messages/MOSDECSubOpRead.h",
           "src/messages/MOSDECSubOpReadReply.h", "src/messages/MOSDPeeringOp.h",
           "src/messages/MOSDFastDispatchOp.h", "src/osd/osd_types.h", "src/osd/osd_types.cc",
           "src/osd/ECMsgTypes.h", "src/osd/ECMsgTypes.cc", "src/os/Transaction.h", "src/common/hobject.h",
           "src/common/hobject.cc", "src/include/encoding.h", "src/include/ceph_features.h",
           "src/msg/Message.h", "src/msg/Message.cc", "src/msg/async/frames_v2.h")


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in (".front.bin", ".header.bin", ".middle.bin", ".data.bin")}
    expected |= {name + ".structure.bin" for name in STRUCTURES}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native OSD-role peering artifact set differs")
    fixtures = {}
    for name, (typ, version, compat, tid, priority, middle, data) in SHAPES.items():
        front = (output / (name + ".front.bin")).read_bytes()
        header = (output / (name + ".header.bin")).read_bytes()
        middle_bytes = (output / (name + ".middle.bin")).read_bytes()
        data_bytes = (output / (name + ".data.bin")).read_bytes()
        fields = HEADER.unpack(header) if len(header) == HEADER.size else None
        if (fields is None or fields[1:5] != (tid, typ, priority, version) or fields[9] != compat or not front
                or bool(middle_bytes) != middle or bool(data_bytes) != data):
            raise RuntimeError("native OSD-role peering message envelope differs: " + name)
        fixtures[name] = dict(type=typ, version=version, compat=compat, tid=tid, priority=priority,
                              header_hex=header.hex(), front_hex=front.hex(), middle_hex=middle_bytes.hex(),
                              data_hex=data_bytes.hex(), front_sha256=hashlib.sha256(front).hexdigest())
    structures = {}
    for name in STRUCTURES:
        value = (output / (name + ".structure.bin")).read_bytes()
        if not value:
            raise RuntimeError("native OSD-role peering structure is empty: " + name)
        structures[name] = value.hex()
    return fixtures, structures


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
    command(["cmake", "-S", str(checkout), "-B", str(builddir)], root, "osd-role-peering-cmake", env)
    command(["cmake", "--build", str(builddir), "--target", TARGET, "-j8"], root, "osd-role-peering-compile", env)
    binary = builddir / "bin" / TARGET
    loader = command(["ldd", str(binary)], root, "osd-role-peering-loader", env)
    if "libceph-common.so.2 => " + str(builddir / "lib") + "/" not in loader:
        raise RuntimeError("OSD-role peering wrapper loaded a foreign native library")
    output = root / "encoded-osd-role-peering"
    if output.exists():
        raise RuntimeError("use a fresh output directory; stale vectors must not be reused")
    command([str(binary), str(output)], root, "osd-role-peering-encode-decode", env)
    fixtures, structures = collect(output)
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
                  encode_features="CEPH_FEATURES_ALL",
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=fixtures, structures=structures)
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
