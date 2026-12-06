#!/usr/bin/env python3
"""Development-only MON-role quorum and service vectors; no product dependency.

Reuse the pinned MPing builder's official Ceph CMake bootstrap unchanged,
then compile a separate wrapper (mon_service_native_encoder.cc) against that
matching native library. The wrapper produces the MON-to-MON messages and the
client and daemon service messages of an accepting MON with native encoders
and checks each with a fresh native decoder. Run it in an owned disposable
container of the pinned image, with a writable tools mount (the bootstrap
touches its wrapper):

    docker run --rm -v <cache>:/work -v <checkout>/tools:/tools <image> \\
        python3 /tools/mon_service_native_encoder.py --work /work \\
        --wrapper /tools/mon_service_native_encoder.cc > proof.json

The last stdout line is the proof; internal/msgr/testdata keeps it as
mon-service-native-provenance.json. The bootstrap MPing vectors are not
counted as MON-role evidence.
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
# name: (type, version, compat). The versions are the Go expectations; the
# wrapper reports the native ones and collect refuses a difference.
SHAPES = {}
SHAPES.update({"probe-%d" % op: (67, 8, 5) for op in range(1, 7)})
SHAPES.update({"sync-%d" % op: (69, 2, 2) for op in (1, 2, 3, 4, 5, 6, 8)})
SHAPES.update({"election-%d" % op: (65, 9, 5) for op in range(1, 5)})
SHAPES.update({"ping-plain": (140, 1, 1), "ping-reply-padded": (140, 1, 1)})
SHAPES.update({"paxos-%d" % op: (66, 4, 3) for op in range(1, 8)})
SHAPES.update({"join": (68, 3, 2), "join-location": (68, 3, 2)})
SHAPES.update({"forward-statfs": (46, 4, 4), "forward-command": (46, 4, 4)})
SHAPES.update({"route-statfs": (47, 3, 3), "route-command": (47, 3, 3), "route-none": (47, 3, 3)})
SHAPES.update({"timecheck-%d" % op: (0x609, 1, 1) for op in range(1, 4)})
SHAPES.update({"scrub-1": (64, 2, 2), "scrub-2": (64, 2, 2), "global-id": (60, 1, 1),
               "used-pending-keys": (141, 1, 1), "health-checks": (0x608, 1, 1),
               "health-checks-empty": (0x608, 1, 1), "log-ack": (53, 1, 1), "log-ack-channel": (53, 1, 1)})
SHAPES.update({"auth": (17, 1, 1), "get-map": (5, 1, 1), "get-osdmap": (6, 1, 1), "subscribe": (15, 3, 1),
               "mon-command": (50, 1, 1), "command": (97, 1, 1), "statfs": (13, 2, 1), "statfs-pool": (13, 2, 1),
               "pool-op": (49, 4, 2), "get-pool-stats": (58, 1, 1), "log": (52, 1, 1), "get-config": (63, 1, 1),
               "get-version": (19, 1, 1), "nvmeof-beacon": (0x801, 1, 1), "nvmeof-beacon-enhanced": (0x801, 2, 2),
               "mds-load-targets": (0x20a, 1, 1), "remove-snaps": (90, 1, 1), "mds-beacon": (100, 8, 6),
               "mgr-beacon": (0x703, 11, 8), "mon-mgr-report": (0x706, 3, 1), "osd-beacon": (79, 3, 1),
               "osd-pg-temp": (78, 2, 1), "osd-mark-me-down": (74, 4, 3)})
SHAPES.update({"auth-reply": (18, 1, 1), "subscribe-ack": (16, 1, 1), "mon-command-ack": (51, 1, 1),
               "command-reply": (98, 1, 1), "statfs-reply": (14, 1, 1), "pool-op-reply": (48, 1, 1),
               "pool-op-reply-data": (48, 1, 1), "get-pool-stats-reply": (59, 2, 1), "log-push": (52, 1, 1),
               "config": (62, 1, 1), "get-version-reply": (20, 2, 2), "monmap": (4, 1, 1), "osdmap": (41, 4, 3),
               "mdsmap": (21, 2, 1), "fsmap": (45, 1, 1), "fsmap-user": (103, 1, 1), "mgrmap": (0x704, 1, 1),
               "servicemap": (0x707, 1, 1), "mgr-digest": (0x705, 1, 1), "nvmeof-map": (0x800, 1, 1),
               "remove-snaps-push": (90, 1, 1)})
# Messages whose head front is also written under the oldest version of
# the compat range.
OLDER = ("probe", "election", "paxos", "join", "subscribe", "statfs", "pool-op", "mds-beacon", "mgr-beacon",
         "mon-mgr-report", "osd-beacon", "osd-pg-temp", "osd-mark-me-down")
STRUCTURES = ("health-checks", "health-checks-empty", "get-pool-stats-reply", "monmap", "mdsmap", "fsmap",
              "fsmap-user", "mgrmap", "servicemap")


def collect(output):
    expected = {name + suffix for name in SHAPES for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin")}
    expected |= {name + "-older" + suffix for name in OLDER for suffix in (".header.bin", ".front.bin", ".native")}
    expected |= {name + ".structure.bin" for name in STRUCTURES}
    if {path.name for path in output.iterdir()} != expected:
        raise RuntimeError("native MON-service artifact set differs")
    fixtures, differences = {}, []
    for name, (typ, version, compat) in SHAPES.items():
        part = lambda suffix: (output / (name + suffix)).read_bytes()
        header = part(".header.bin")
        fields = HEADER.unpack(header) if len(header) == HEADER.size else None
        if fields is None or fields[2] != typ or fields[4] != version or fields[9] != compat:
            differences.append(name if fields is None else "%s %d/%d" % (name, fields[4], fields[9]))
            continue
        fixture = dict(type=typ, version=version, compat=compat, priority=fields[3], tid=fields[1],
                       header_hex=header.hex(), front_hex=part(".front.bin").hex())
        for segment in ("middle", "data"):
            value = part("." + segment + ".bin")
            if value:
                fixture[segment + "_hex"] = value.hex()
        fixtures[name] = fixture
    if differences:
        raise RuntimeError("native MON-service message envelope differs: " + ", ".join(sorted(differences)))
    for name in OLDER:
        base = next(fixture for key, fixture in fixtures.items() if key == name or key.startswith(name + "-"))
        header = (output / (name + "-older.header.bin")).read_bytes()
        fields = HEADER.unpack(header)
        if fields[2] != base["type"] or not fields[9] <= fields[4] < base["version"]:
            raise RuntimeError("native MON-service older envelope differs: " + name)
        native = (output / (name + "-older.native")).read_text()
        if native not in ("admitted", "refused"):
            raise RuntimeError("native MON-service older verdict differs: " + name)
        fixtures[name + "-older"] = dict(type=fields[2], version=fields[4], compat=fields[9], header_hex=header.hex(),
                                         front_hex=(output / (name + "-older.front.bin")).read_bytes().hex(),
                                         native_admitted=native == "admitted")
    for name in STRUCTURES:
        fixtures[name]["structure_hex"] = (output / (name + ".structure.bin")).read_bytes().hex()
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
    target = "mon_service_native_encoder"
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
    command(["cmake", "-S", str(checkout), "-B", str(builddir)], root, "mon-service-cmake", env)
    command(["cmake", "--build", str(builddir), "--target", target, "-j8"], root, "mon-service-compile", env)
    binary = builddir / "bin" / target
    loader = command(["ldd", str(binary)], root, "mon-service-loader", env)
    if "libceph-common.so.2 => " + str(builddir / "lib") + "/" not in loader:
        raise RuntimeError("MON-service wrapper loaded a foreign native library")
    output = root / "encoded-mon-service"
    if output.exists():
        raise RuntimeError("use a fresh output directory; stale vectors must not be reused")
    command([str(binary), str(output)], root, "mon-service-encode-decode", env)
    result = {key: proof[key] for key in
              ("ceph_commit", "image", "source_archive_url", "source_archive_sha256",
               "pinned_submodules", "header_proof_scope", "offline_transport_inputs")}
    digest = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
    sources = ["src/messages/" + name + ".h" for name in (
        "MAuth", "MAuthReply", "MCommand", "MCommandReply", "MConfig", "MFSMap", "MFSMapUser", "MForward",
        "MGetConfig", "MGetPoolStats", "MGetPoolStatsReply", "MLog", "MLogAck", "MMDSBeacon", "MMDSLoadTargets",
        "MMDSMap", "MMgrBeacon", "MMgrDigest", "MMgrMap", "MMonCommand", "MMonCommandAck", "MMonElection",
        "MMonGetMap", "MMonGetOSDMap", "MMonGetVersion", "MMonGetVersionReply", "MMonGlobalID", "MMonHealthChecks",
        "MMonJoin", "MMonMap", "MMonMgrReport", "MMonPaxos", "MMonPing", "MMonProbe", "MMonScrub", "MMonSubscribe",
        "MMonSubscribeAck", "MMonSync", "MMonUsedPendingKeys", "MNVMeofGwBeacon", "MNVMeofGwMap", "MOSDBeacon",
        "MOSDMap", "MOSDMarkMeDown", "MOSDPGTemp", "MPoolOp", "MPoolOpReply", "MRemoveSnaps", "MRoute",
        "MServiceMap", "MStatfs", "MStatfsReply", "MTimeCheck2", "PaxosServiceMessage")]
    sources += ["src/msg/Message.cc", "src/msg/Message.h", "src/msg/async/frames_v2.h", "src/mon/mon_types.h",
                "src/mon/health_check.h", "src/mon/MonCap.cc", "src/common/LogEntry.cc", "src/include/encoding.h"]
    result.update(build_architecture=platform.machine(),
                  generated_config_sha256=digest(builddir / "include/acconfig.h"),
                  native_library_sha256=digest(builddir / "lib/libceph-common.so.2"),
                  binary_sha256=digest(binary), wrapper_sha256=digest(wrapper),
                  build_driver_sha256=digest(Path(__file__)),
                  bootstrap_sources_sha256={name: digest(tools / name) for name in
                                            ("mon_ping_native_encoder.py", "mon_ping_native_encoder.cc")},
                  source_files_sha256={path: digest(checkout / path) for path in sources},
                  session_features=dict(mon_peer="0x2e07069292b5c036", client="0x2a0004003080ba36",
                                        osd="0x2e0106101284aa37", mds="0x2a0004003080aa37", mgr="0x2a0004001080aa36"),
                  canonical_message_encode_verified=True, native_payload_decoder_verified=True,
                  matching_native_loader_verified=True, fixtures=collect(output))
    print(json.dumps(result, sort_keys=True), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--wrapper", type=Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
