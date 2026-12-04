#!/usr/bin/env python3
"""Closed opcode-inventory request oracle using unchanged native SDK helpers.

Development only: pinned LGPL-2.1 Ceph codecs and official generated config.
This produces request wire evidence for the six implemented opcodes that no
other retained native suite encodes: ISDIRTY, UNDIRTY, SET_REDIRECT,
UNSET_MANIFEST, PGNLS_FILTER and SCRUBLS. It proves request bytes only, not
dirty, manifest or scrub state, or server execution. Existing producers,
drivers and proofs are unchanged.

The archive audit covers this oracle's own source set (SOURCE_FILES): the
shared IgnoreCache set plus every out-of-line definition the new helpers
reach. is_dirty, undirty, set_redirect, unset_manifest and pg_nls (with
add_pgls_filter) are inline in osdc/Objecter.h; ObjectOperation::scrub_ls is
defined in osdc/Objecter.cc, scrub_ls_arg_t::encode in common/scrub_types.cc,
the PGNLS cookie's hobject_t::encode in common/hobject.cc and the redirect
target's object_locator_t::encode in osd/osd_types.cc.
"""
import argparse
import contextlib
import hashlib
import json
import os
import pathlib
import platform
import struct
import sys
import tarfile

import mon_ping_native_encoder as sdk
import osd_ignore_cache_native_encoder as helpers
from osd_ignore_cache_native_encoder import CaptureProof, check_binding, digest

TARGET = "osd_inventory_native_encoder"
# Default implemented features without the OSD_CACHEPOOL capability (bit 35).
FEATURES = {6: 3026423347916342070, 8: 3386711319181820726, 9: 3387274269135242038}
HEADER = struct.Struct("<QQHHHIHQBHH")
# Sources compared with the pinned archive before and after the build. The
# IgnoreCache driver's own set is not changed; this oracle adds its own
# out-of-line producers and the headers that declare them.
SOURCE_FILES = helpers.SOURCE_FILES + (
    "src/osdc/Objecter.cc", "src/common/scrub_types.h", "src/common/scrub_types.cc",
    "src/common/hobject.h", "src/common/hobject.cc", "src/osd/osd_types.h",
    "src/osd/osd_types.cc", "src/include/object.h", "src/include/rados/rados_types.hpp")
SHAPES = ("isdirty", "undirty", "set-redirect", "unset-manifest",
          "pgnls-filter", "scrubls-objects", "scrubls-snapsets")
ONDISK, WRITE, READ, PGOP, RETURNVEC = 0x4, 0x20, 0x10, 0x400, 0x4000000
NOSNAP = (1 << 64) - 2
# Independent model of each closed shape: opcode, mode flag and whether it is
# a PG operation. Writes carry an explicit mtime. Sources: include/rados.h,
# osdc/Objecter.h is_dirty/undirty/set_redirect/unset_manifest/pg_nls,
# osdc/Objecter.cc scrub_ls at the pinned tag.
MODEL = {
    "isdirty": (0x121d, READ, False),
    "undirty": (0x221c, WRITE, False),
    "set-redirect": (0x2227, WRITE, False),
    "unset-manifest": (0x222a, WRITE, False),
    "pgnls-filter": (0x1506, READ, True),
    "scrubls-objects": (0x1507, READ, True),
    "scrubls-snapsets": (0x1507, READ, True),
}
MTIME = (1700000000, 123456789)


def string(value):
    raw = value.encode()
    return struct.pack("<I", len(raw)) + raw


def versioned(version, compat, body):
    return bytes([version, compat]) + struct.pack("<I", len(body)) + body


def locator(pool, key, namespace, hash_value):
    # object_locator_t v6: compat 3 unless an explicit hash is carried.
    body = struct.pack("<qi", pool, -1) + string(key) + string(namespace) + struct.pack("<q", hash_value)
    return versioned(6, 3 if hash_value == -1 else 6, body)


def empty_cursor():
    # hobject_t() as collection_list_handle_t: v4/compat3, pool INT64_MIN.
    body = string("") + string("") + struct.pack("<QIB", 0, 0, 0) + string("") + struct.pack("<q", -(1 << 63))
    return versioned(4, 3, body)


def scrub_arg(snapsets):
    # scrub_ls_arg_t v1: interval, get_snapsets, start_after name/nspace/snap, max.
    body = struct.pack("<II", 9, snapsets) + string("o") + string("n") + struct.pack("<QQ", 4, 5)
    return versioned(1, 1, body)


def expected_operations(shape):
    code = MODEL[shape][0]
    union, indata = bytes(28), b""
    if shape == "set-redirect":
        # copy_from: snapid, src_version, flags, src_fadvise_flags.
        union = struct.pack("<QQBI", NOSNAP, 5, 0, 0).ljust(28, b"\0")
        indata = string("redirect-target") + locator(7, "redirect-key", "tenant", -1)
    elif shape == "pgnls-filter":
        union = struct.pack("<QI", 2, 9).ljust(28, b"\0")
        indata = (string("pg") + string("filter") + string("plain") + string("_kx") + string("v") +
                  empty_cursor())
    elif shape.startswith("scrubls-"):
        indata = scrub_arg(1 if shape == "scrubls-snapsets" else 0)
    return [dict(code=code, flags=0, payload_len=len(indata), union_hex=union.hex(),
                 indata_hex=indata.hex(), outdata_hex="", result=0)]


def expected_identity(version, shape):
    code, mode, pg = MODEL[shape]
    features = FEATURES[version]
    flags = ONDISK | RETURNVEC | mode | (PGOP if pg else 0)
    mtime = MTIME if mode == WRITE else (0, 0)
    if pg:
        namespace = "tenant" if shape == "pgnls-filter" else ""
        return dict(features=features, flags=flags, pool=7, seed=0x44, shard=-1, raw_hash=0x44,
                    client_inc=1, reqid_inc=1, reqid_tid=77, epoch=11, locator_hash=0x44,
                    object="", key="", namespace=namespace, snap=NOSNAP, snap_seq=0, snaps=[],
                    retry_attempt=0, mtime_seconds=0, mtime_nanoseconds=0, otel_valid=False,
                    finish_decode_performed=version >= 8, second_finish_decode_needed=False,
                    operations=expected_operations(shape))
    return dict(features=features, flags=flags, pool=7, seed=0x11223344 if version == 6 else 0x44,
                shard=-1, raw_hash=0x11223344, client_inc=1, reqid_inc=1, reqid_tid=77, epoch=11,
                locator_hash=-1, object="inventory-codec", key="route-key", namespace="tenant",
                snap=NOSNAP, snap_seq=0, snaps=[], retry_attempt=0, mtime_seconds=mtime[0],
                mtime_nanoseconds=mtime[1], otel_valid=False, finish_decode_performed=version >= 8,
                second_finish_decode_needed=False, operations=expected_operations(shape))


def original_sources(root, checkout):
    """Hash every audited source after checking it equals the pinned archive."""
    result = {}
    with tarfile.open(root / "source.tar.gz", "r:gz") as archive:
        for relative in SOURCE_FILES:
            try:
                archived = archive.extractfile("ceph-" + sdk.COMMIT + "/" + relative)
            except KeyError:
                archived = None
            path = checkout / relative
            if archived is None or not path.is_file() or archived.read() != path.read_bytes():
                raise RuntimeError("native producer source differs from official archive: " + relative)
            result[relative] = digest(path)
    return result


def exact(got, want):
    # bool is an int subclass: preserve JSON type as part of the proof contract.
    if type(got) is not type(want):
        return False
    if isinstance(want, dict):
        return got.keys() == want.keys() and all(exact(got[k], v) for k, v in want.items())
    if isinstance(want, list):
        return len(got) == len(want) and all(exact(a, b) for a, b in zip(got, want))
    return got == want


def collect(output):
    names = {f"inventory-native-v{v}-{shape}" for v in FEATURES for shape in SHAPES}
    expected_files = {name + suffix for name in names
                      for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin", ".decoded.json")}
    if {p.name for p in output.iterdir()} != expected_files:
        raise RuntimeError("native output must be exactly 21 requests x 5 files; no replies")
    fixtures = {}
    for version, features in FEATURES.items():
        if features & (1 << 35):
            raise RuntimeError("inventory requests must not carry the cache-pool capability")
        for shape in SHAPES:
            name = f"inventory-native-v{version}-{shape}"
            for suffix in (".header.bin", ".front.bin", ".middle.bin", ".data.bin", ".decoded.json"):
                path = output / (name + suffix)
                if not path.is_file() or path.stat().st_size > 16384:
                    raise RuntimeError("native evidence segment is missing or unbounded: " + name)
            parts = {part: (output / (name + "." + part + ".bin")).read_bytes()
                     for part in ("header", "front", "middle", "data")}
            h, front, data = parts["header"], parts["front"], parts["data"]
            if len(h) != HEADER.size or parts["middle"]:
                raise RuntimeError("native canonical request envelope differs: " + name)
            if HEADER.unpack(h) != (1, 77, 42, 127, version, 0, 0, 3, 1, 3, 0):
                raise RuntimeError("native canonical request header differs: " + name)
            decoded = json.loads((output / (name + ".decoded.json")).read_text())
            expected = expected_identity(version, shape)
            if not exact(decoded, expected):
                raise RuntimeError("fresh native decoded identity/operations differ: " + name)
            offset = 8 if version == 6 else 32
            if int.from_bytes(front[offset:offset+4], "little") != expected["flags"]:
                raise RuntimeError("native front flags disagree with decoder")
            if version >= 8 and (front[63:87] != bytes(24) or int.from_bytes(front[-8:], "little") != features):
                raise RuntimeError("native trace/features differ")
            if version == 9 and front[87:94] != bytes.fromhex("01010100000000"):
                raise RuntimeError("native v9 trace must have the invalid empty envelope")
            operations = expected["operations"]
            packed_ops = len(operations).to_bytes(2, "little") + b"".join(
                struct.pack("<HI", op["code"], op["flags"]) + bytes.fromhex(op["union_hex"]) +
                struct.pack("<I", op["payload_len"]) for op in operations)
            if front.count(packed_ops) != 1:
                raise RuntimeError("native wire op count/order/packed union differs: " + name)
            if data != b"".join(bytes.fromhex(op["indata_hex"]) for op in operations):
                raise RuntimeError("native data segment is not the ordered operation input: " + name)
            fixture = dict(version=version, shape=shape, decoded=decoded)
            for part, raw in parts.items():
                fixture[part + "_hex"] = raw.hex()
                fixture[part + "_sha256"] = hashlib.sha256(raw).hexdigest()
            fixtures[name] = fixture
    return fixtures


def build(root, wrapper):
    if platform.machine() != "x86_64":
        raise RuntimeError("this retained oracle requires the owned Linux amd64 SDK cache")
    shared = pathlib.Path(sdk.__file__).resolve()
    mping = shared.with_suffix(".cc")
    if (wrapper.parent != shared.parent or pathlib.Path(helpers.__file__).resolve().parent != shared.parent
            or not wrapper.is_file() or not mping.is_file()):
        raise RuntimeError("new and shared native sources must be explicit siblings")
    checkout = root / ("ceph-" + sdk.COMMIT)
    cmake = checkout / "src/CMakeLists.txt"
    check_binding(cmake, "mon_ping_native_encoder", mping)
    check_binding(cmake, TARGET, wrapper)
    capture = CaptureProof(sys.stdout)
    with contextlib.redirect_stdout(capture):
        sdk.build(root, mping)
    base = capture.proof
    if not base or base["build_architecture"] != "x86_64":
        raise RuntimeError("shared SDK build did not provide fresh architecture/source proof")
    sources = original_sources(root, checkout)
    if not check_binding(cmake, TARGET, wrapper):
        with cmake.open("a") as out:
            out.write("\nif(EXISTS " + str(wrapper) + ")\nadd_executable(" + TARGET + " " + str(wrapper) + ")\n"
                      "target_link_libraries(" + TARGET + " PRIVATE ceph-common ${ceph_common_deps})\n"
                      "target_compile_features(" + TARGET + " PRIVATE cxx_std_20)\nendif()\n")
    builddir = root / "build"
    environment = dict(os.environ)
    environment["PATH"] = "/opt/rh/gcc-toolset-14/root/usr/bin:" + environment["PATH"]
    environment["LD_LIBRARY_PATH"] = str(builddir / "lib") + ":/opt/rh/gcc-toolset-14/root/usr/lib64"
    sdk.command(["cmake", "-S", str(checkout), "-B", str(builddir)], root, "inventory-cmake", environment)
    config, cache = builddir / "include/acconfig.h", builddir / "CMakeCache.txt"
    if b"/* #undef HAVE_JAEGER */" not in config.read_bytes() or b"WITH_JAEGER:BOOL=OFF\n" not in cache.read_bytes():
        raise RuntimeError("official native SDK does not prove WITH_JAEGER=OFF")
    os.utime(wrapper, None)
    sdk.command(["cmake", "--build", str(builddir), "--target", TARGET, "-j4"], root, "inventory-compilation", environment)
    units = [item for item in json.loads((builddir / "compile_commands.json").read_text()) if item["file"] == str(wrapper)]
    if len(units) != 1:
        raise RuntimeError("native compile database does not bind the exact wrapper")
    binary, library = builddir / ("bin/" + TARGET), builddir / "lib/libceph-common.so.2"
    for path in (binary, library):
        h = path.read_bytes()[:20]
        if h[:6] != b"\x7fELF\x02\x01" or int.from_bytes(h[18:20], "little") != 62:
            raise RuntimeError("native ELF is not amd64: " + str(path))
    loader = sdk.command(["ldd", str(binary)], root, "inventory-loader", environment)
    common = next((line for line in loader.splitlines() if "libceph-common.so" in line), "")
    if "=> " + str(builddir / "lib") + "/" not in common:
        raise RuntimeError("native encoder loads an unrelated ceph-common")
    output = root / "encoded-inventory"
    if output.exists():
        raise RuntimeError("preserve earlier native output; use a new output path/cache copy")
    sdk.command([str(binary), str(output)], root, "inventory-native-encoding", environment)
    if original_sources(root, checkout) != sources:
        raise RuntimeError("native source changed during build")
    result = dict(base)
    result.update(wrapper_sha256=digest(wrapper), build_driver_sha256=digest(pathlib.Path(__file__)),
                  shared_build_driver_sha256=digest(shared), shared_wrapper_sha256=digest(mping),
                  helper_build_driver_sha256=digest(pathlib.Path(helpers.__file__)),
                  binary_sha256=digest(binary), native_library_sha256=digest(library),
                  compiler_binary_sha256=digest(pathlib.Path("/opt/rh/gcc-toolset-14/root/usr/bin/g++")),
                  generated_config_sha256=digest(config), cmake_cache_sha256=digest(cache),
                  source_files_sha256=sources, loader_audit=loader, fixtures=collect(output),
                  sdk_tracing=dict(cmake_option="WITH_JAEGER=OFF", have_jaeger=False),
                  producer_contract="21 fresh canonical MOSDOp requests: v6/v8/v9 x 7 closed single-operation shapes (isdirty, undirty, set-redirect, unset-manifest, pgnls-filter, scrubls-objects, scrubls-snapsets) built by the native ObjectOperation helpers, head replicated NO_SHARD, default features without OSD_CACHEPOOL, no constructed replies or server execution claim; source_files_sha256 binds the inline helpers' Objecter.h and the out-of-line producers in Objecter.cc (scrub_ls), scrub_types.cc, hobject.cc and osd_types.cc to the pinned archive",
                  status="native canonical encoder and separate fresh decoder verified; offline envelope projection, not live ProtocolV2 execution")
    result.pop("launcher_sha256", None)
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve())
