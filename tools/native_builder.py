"""Build an offline native wrapper in the pinned disposable SDK."""
import argparse
from typing import NamedTuple
import tempfile
import native_env
import hashlib
import json
import os
import pathlib
import platform
import re
import shutil
import struct
import subprocess
import tarfile
import time
import urllib.error
import urllib.request

HEADER = struct.Struct("<QQHHHIHQBHH")


def exact(got, want):
    # bool is an int subclass: preserve JSON type as part of the proof contract.
    if type(got) is not type(want):
        return False
    if isinstance(want, dict):
        return got.keys() == want.keys() and all(exact(got[k], v) for k, v in want.items())
    if isinstance(want, list):
        return len(got) == len(want) and all(exact(a, b) for a, b in zip(got, want))
    return got == want


SOURCE_FILES = ("src/messages/MOSDOp.h", "src/osdc/Objecter.h", "src/include/rados.h",
                "src/include/ceph_features.h", "src/msg/Message.h", "src/msg/Message.cc",
                "src/msg/async/frames_v2.h", "src/common/tracer.h")


# A retained producer is an explicit replay choice, never a family default.
RETAINED = dict(family="tentacle", number=20, version="20.2.4",
                commit="7f793731f1b39eb4f465e960113d2363c311b964",
                image="quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9")
PRODUCERS = {**native_env.RELEASES, RETAINED["version"]: RETAINED}
SELECTION = os.environ.get("CEPH_MSGR_NATIVE_CEPH", native_env.REFERENCE)
RELEASE = PRODUCERS[SELECTION]
COMMIT, IMAGE = RELEASE["commit"], RELEASE["image"]

# Ceph v20.2.6. Refresh from .gitmodules and git ls-tree -r <commit>
# (mode 160000) together. Cold builds need only public codeload archives.
TENTACLE_LINKS = {
    "src/BLAKE3": ("BLAKE3-team/BLAKE3", "92e4cd71be48fdf9a79e88ef37b8f415ec5ac210"),
    "src/erasure-code/jerasure/gf-complete": ("ceph/gf-complete", "7e61b44404f0ed410c83cfd3947a52e88ae044e1"),
    "src/erasure-code/jerasure/jerasure": ("ceph/jerasure", "96c76b89d661c163f65a014b8042c9354ccf7f31"),
    "src/fmt": ("ceph/fmt", "0c9fce2ffefecfdce794e1859584e25877b7b592"),
    "src/isa-l": ("ceph/isa-l", "bee5180a1517f8b5e70b02fcd66790c623536c5d"),
    "src/rocksdb": ("ceph/rocksdb", "9fa4990159853479a222244574ca41202e4c95c1"),
    "src/xxHash": ("ceph/xxHash", "bbb27a5efb85b92a0486cf361a8635715a53f6ba"),
    "src/zstd": ("facebook/zstd", "b706286adbba780006a47ef92df0ad7a785666b6"),
}


GITLINKS_BY_COMMIT = {
    RETAINED["commit"]: TENTACLE_LINKS,
    "93037348b1a1afd7601232d52dd4748e7f9c75f5": TENTACLE_LINKS,
    "8d786039e2c281d4fabce0ca5097a5873a169fc7": {
        **TENTACLE_LINKS,
        "src/fmt": ("ceph/fmt", "123913715afeb8a437e6388b4473fcc4753e1c9a"),
        "src/isa-l": ("ceph/isa-l", "c196241ae89b1aa4f62efeb849a937c011b3a926"),
        "src/rocksdb": ("ceph/rocksdb", "24ea35870fe9b3ba15285ec8746ba97ed5d67ff3"),
        "src/zstd": ("facebook/zstd", "794ea1b0afca0f020f4e57b6732332231fb23c70"),
    },
    "ebce2c3675aed40eb2fbcef1552c953a3c6430c0": {
        **{k: v for k, v in TENTACLE_LINKS.items() if k != "src/BLAKE3"},
        "src/fmt": ("ceph/fmt", "a33701196adfad74917046096bf5a2aa0ab0bb50"),
        "src/xxHash": ("ceph/xxHash", "1f40c6511fa8dd9d2e337ca8c9bc18b3e87663c9"),
    },
}
GITLINKS_BY_COMMIT["6b0e988052ec84cf2d4a54ff9bbbc5e720b621ad"] = {
    **GITLINKS_BY_COMMIT["ebce2c3675aed40eb2fbcef1552c953a3c6430c0"],
    "src/dmclock": ("ceph/dmclock", "e4ccdcfa828c84b8ea775a928118f2b8012d0f42"),
    "src/spawn": ("ceph/spawn", "9ee6d12f35ab2fa48b469f13b4830a5e5cfde45e"),
}
GITLINKS_BY_COMMIT["f817ceb7f187defb1d021d6328fa833eb8e943b3"] = {
    **GITLINKS_BY_COMMIT["6b0e988052ec84cf2d4a54ff9bbbc5e720b621ad"],
    "src/fmt": ("ceph/fmt", "427b53405442872decb69d9735db0fa64106ebe2"),
    "src/rocksdb": ("ceph/rocksdb", "c540de6f709b66efd41436694f72d6f7986a325b"),
}
GITLINKS = GITLINKS_BY_COMMIT[COMMIT]


def fetch_archive(path, repository, revision):
    if path.is_file():
        return
    url = f"https://codeload.github.com/{repository}/tar.gz/{revision}"
    for attempt in range(3):
        try:
            response = urllib.request.urlopen(url, timeout=60)
        except urllib.error.HTTPError as error:
            error.close()
            headers = error.headers or {}
            limited = headers.get("X-RateLimit-Remaining") == "0"
            retry = headers.get("Retry-After")
            if attempt == 2 or not (error.code == 429 or (error.code == 403 and (limited or retry))):
                raise
            # Respect the server's minimum wait or fail within the build budget.
            try:
                delay = int(retry) if retry else 2 ** attempt
                if (limited or error.code == 429) and "X-RateLimit-Reset" in headers:
                    delay = max(delay, int(headers["X-RateLimit-Reset"]) - int(time.time()) + 1)
            except ValueError:
                raise error from None
            if not 0 <= delay <= 30:
                raise
            time.sleep(max(1, delay))
            continue
        partial = path.with_suffix(".part")
        try:
            with response, partial.open("wb") as out:
                shutil.copyfileobj(response, out, 8 << 20)
            partial.replace(path)
        finally:
            partial.unlink(missing_ok=True)
        return


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def register_target(cmake, target, wrapper, sources):
    """Register the owned executable once or refuse a different cached binding."""
    inputs = [str(wrapper), *("${CMAKE_SOURCE_DIR}/" + path for path in sources)]
    extra = " MSGR_RETAINED_TENTACLE" if RELEASE == RETAINED else ""
    block = (f"if(EXISTS {wrapper})\n"
             f"add_executable({target} {' '.join(inputs)})\n"
             f"target_link_libraries({target} PRIVATE ceph-common ${{ceph_common_deps}})\n"
             f"target_compile_definitions({target} PRIVATE MSGR_CEPH_RELEASE={RELEASE['number']}{extra})\n"
             f"target_compile_features({target} PRIVATE cxx_std_20)\nendif()\n")
    text = cmake.read_text()
    bindings = re.findall(r"add_executable\(\s*" + re.escape(target) + r"(?:\s|\))", text)
    if bindings:
        if len(bindings) != 1 or block not in text:
            raise RuntimeError("cached wrapper target differs from the owned SDK block: " + target)
        return
    with cmake.open("a") as out:
        out.write("\n" + block)


def original_sources(root, checkout):
    result = {}
    with tarfile.open(root / "source.tar.gz", "r:gz") as archive:
        for relative in SOURCE_FILES:
            archived = archive.extractfile("ceph-" + COMMIT + "/" + relative)
            if archived is None or archived.read() != (checkout / relative).read_bytes():
                raise RuntimeError("native producer source differs from official archive: " + relative)
            result[relative] = digest(checkout / relative)
    return result


def command(argv, cwd, label, env=None):
    (cwd / "stage.txt").write_text(label + "\n")
    print("STEP " + label, flush=True)
    # Compilation includes CMake's Boost download. Leave five minutes of
    # the vector job for package setup, configuration and the native run.
    timeout = 1800 if label == "native-encoder-compilation" else 1200
    result = subprocess.run(argv, cwd=cwd, env=env, text=True, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, timeout=timeout)
    (cwd / (label + ".log")).write_text(result.stdout)
    print(result.stdout[-12000:], flush=True)
    if result.returncode:
        raise RuntimeError(label + " exit=" + str(result.returncode))
    return result.stdout


class NativeBuild(NamedTuple):
    archive: pathlib.Path
    source_modules: dict
    config: pathlib.Path
    builddir: pathlib.Path
    binary: pathlib.Path
    loader: str
    output: pathlib.Path
    environment: dict
    machine: str
    compiler: str
    sdk: object
    observed: str

    def receipt(self, wrapper, driver):
        includes = wrapper.read_text()
        headers = {}
        if '#include "native_vector.h"' in includes:
            headers["vector_header_sha256"] = digest(wrapper.with_name("native_vector.h"))
        if headers or '#include "native_bytes.h"' in includes:
            headers["bytes_header_sha256"] = digest(wrapper.with_name("native_bytes.h"))
        return {
            "ceph_release": RELEASE["family"],
            "ceph_version": self.observed,
            "ceph_commit": COMMIT,
            "image": IMAGE,
            "source_archive_sha256": hashlib.sha256(self.archive.read_bytes()).hexdigest(),
            "source_archive_url": "https://codeload.github.com/ceph/ceph/tar.gz/" + COMMIT,
            "pinned_submodules": self.source_modules,
            "generated_config_sha256": hashlib.sha256(self.config.read_bytes()).hexdigest(),
            "wrapper_sha256": digest(wrapper),
            **headers,
            "build_driver_sha256": hashlib.sha256(pathlib.Path(driver).read_bytes()).hexdigest(),
            "bootstrap_sources_sha256": {
                name: digest(pathlib.Path(__file__).with_name(name))
                for name in ("native_builder.py", "native_env.py", "native_features.h", "native_features.py")
            },
            "binary_sha256": hashlib.sha256(self.binary.read_bytes()).hexdigest(),
            "native_library_sha256": hashlib.sha256((self.builddir / "lib/libceph-common.so.2").read_bytes()).hexdigest(),
            "native_library": "ceph-common built from the same pinned source and official generated configuration as the wrapper",
            "loader_audit": self.loader,
        }


def build_sdk(root, wrapper, build_target, output_name, *, run=command, check_config=None, jobs=2, unique_output=False, sources=()):
    if not pathlib.Path("/.dockerenv").is_file():
        raise RuntimeError("native development packages may only be installed in an owned disposable Docker container")
    root.mkdir(parents=True, exist_ok=True)
    observed = run(["ceph", "--version"], root, "container-version").strip()
    if not native_env.reports_release(observed, RELEASE):
        raise RuntimeError(f"container {observed!r} differs from selected {IMAGE}")
    machine = platform.machine()
    for system in (root / "build/CMakeFiles").glob("*/CMakeSystem.cmake"):
        match = re.search(r'set\(CMAKE_SYSTEM_PROCESSOR "([^"]+)"\)', system.read_text())
        if match and match.group(1) != machine:
            raise RuntimeError("native cache architecture differs: " + match.group(1) + " != " + machine + "; use a fresh cache")
    environment = dict(os.environ)
    packages = ["gcc-toolset-14-gcc-c++", "cmake", "ninja-build", "boost-devel",
                "fmt-devel", "openssl-devel", "libuuid-devel", "libaio-devel",
                "libcurl-devel", "zlib-devel", "gperf", "gperftools-devel",
                "gcc-toolset-14-libatomic-devel", "snappy-devel", "lz4-devel",
                "python3-devel", "libcap-ng-devel", "systemd-devel",
                "libblkid-devel", "keyutils-libs-devel", "libcap-devel", "python3-Cython"]
    # Rocky 10 ships GCC 14 as its system compiler.
    prefix = "/opt/rh/gcc-toolset-14/root/usr"
    if RELEASE["family"] == "umbrella":
        prefix = "/usr"
        packages = ["gcc-c++", "libatomic"] + [name for name in packages if not name.startswith("gcc-toolset-")]
    run(["dnf", "-y", "--disablerepo=*", "--enablerepo=baseos", "--enablerepo=appstream", "--enablerepo=crb", "--enablerepo=epel", "--setopt=install_weak_deps=False", "--setopt=cachedir=" + str(root / "dnf-cache"), "install", *packages], root, "development-packages")
    compiler = prefix + "/bin/g++"
    if not pathlib.Path(compiler).is_file():
        raise RuntimeError("native C++20 compiler was not installed")
    environment["PATH"] = prefix + "/bin:" + environment["PATH"]
    environment["LD_LIBRARY_PATH"] = prefix + "/lib64"
    archive = root / "source.tar.gz"
    checkout = root / ("ceph-" + COMMIT)
    (root / "stage.txt").write_text("pinned-codeload-source\n")
    print("STEP pinned-codeload-source", flush=True)
    fetch_archive(archive, "ceph/ceph", COMMIT)
    if not checkout.is_dir():
        with tarfile.open(archive, "r:gz") as source:
            members = []
            for member in source.getmembers():
                name = pathlib.PurePosixPath(member.name)
                if name.is_absolute() or ".." in name.parts:
                    raise RuntimeError("unsafe pinned source archive path")
                if member.isdir() or member.isfile():
                    members.append(member)
            source.extractall(root, members=members)
    # The public SDK forwards several headers with tracked relative symlinks.
    # Restore only those original include links after regular-file extraction,
    # validating both ends stay inside the immutable source checkout.
    with tarfile.open(archive, "r:gz") as source:
        for member in source.getmembers():
            name = pathlib.PurePosixPath(member.name)
            relative = name.relative_to("ceph-" + COMMIT)
            if not member.issym() or relative.parts[:2] != ("src", "include"):
                continue
            destination = checkout / relative
            target = pathlib.PurePosixPath(member.linkname)
            if target.is_absolute() or ".." in relative.parts:
                raise RuntimeError("unsafe native SDK header link")
            resolved = (destination.parent / member.linkname).resolve()
            if checkout.resolve() not in resolved.parents or not resolved.is_file():
                raise RuntimeError("native SDK header link leaves source checkout")
            if not destination.exists():
                destination.symlink_to(member.linkname)
    # codeload identifies the immutable source by its requested commit; this
    # generated metadata serves Ceph's version-header generator, not proof of
    # a downloaded release tag. Archive hash/URL and gitlink hashes are retained.
    (checkout / "src/.git_version").write_text(COMMIT + "\nv" + RELEASE["version"] + "\n")
    source_modules = {}
    for path, (repo, sha) in GITLINKS.items():
        tar = root / (sha + ".tar.gz")
        fetch_archive(tar, repo, sha)
        destination = checkout / path
        destination.mkdir(parents=True, exist_ok=True)
        if not any(destination.iterdir()):
            temporary = root / ("submodule-" + sha)
            temporary.mkdir(exist_ok=True)
            with tarfile.open(tar, "r:gz") as source:
                members = []
                for member in source.getmembers():
                    name = pathlib.PurePosixPath(member.name)
                    if name.is_absolute() or ".." in name.parts:
                        raise RuntimeError("unsafe pinned submodule archive path")
                    if member.isdir() or member.isfile():
                        members.append(member)
                source.extractall(temporary, members=members)
            extracted = next(temporary.iterdir())
            shutil.copytree(extracted, destination, dirs_exist_ok=True)
        source_modules[path] = {"repository": repo, "commit": sha,
                                "archive_sha256": hashlib.sha256(tar.read_bytes()).hexdigest()}
    # Add only our independent test wrapper target to the disposable checkout.
    # All native classes/encoders remain the unchanged pinned implementation.
    register_target(checkout / "src/CMakeLists.txt", build_target, wrapper, sources)

    builddir = root / "build"
    options = ["WITH_TESTS", "WITH_RADOSGW", "WITH_RBD", "WITH_MDS", "WITH_KRBD",
               "WITH_FUSE", "WITH_LTTNG", "WITH_MANPAGE", "WITH_LIBCEPHFS",
               "WITH_CEPHFS_JAVA", "WITH_CEPHFS_PYTHON", "WITH_BLUESTORE",
               "WITH_LIBRADOSSTRIPER", "WITH_JAEGER", "WITH_BLKIN", "WITH_OPENLDAP",
               "WITH_RDMA", "WITH_MGR", "WITH_CEPHFS", "WITH_BABELTRACE",
               "WITH_LIBCEPHSQLITE", "WITH_MGR_DASHBOARD_FRONTEND", "WITH_XFS",
               "WITH_UADK", "WITH_QATLIB", "WITH_QATZIP",
               "WITH_NVMEOF_GATEWAY_MONITOR_CLIENT"]
    configure = ["cmake", "-S", str(checkout), "-B", str(builddir), "-G", "Ninja",
                 "-DCMAKE_CXX_COMPILER=" + compiler,
                 "-DCMAKE_C_COMPILER=" + prefix + "/bin/gcc",
                 "-DWITH_SYSTEM_BOOST=OFF", "-DWITH_SYSTEM_FMT=OFF", "-DBOOST_J=2",
                 "-DCMAKE_BUILD_TYPE=Debug", "-DCMAKE_CXX_FLAGS_DEBUG=-O0 -g0",
                 "-DCMAKE_EXPORT_COMPILE_COMMANDS=ON"]
    if RELEASE["family"] == "umbrella":
        options.extend(["WITH_BREAKPAD", "WITH_CATCH2"])
    if RELEASE["number"] < 19:
        # CTags.cmake of Quincy and Reef otherwise invokes git config in the SDK image.
        configure.append("-DCTAG_EXCLUDES:STRING=dmclock;spawn")
    configure.extend("-D" + option + "=OFF" for option in options)
    run(configure, root, "native-cmake-configuration", environment)
    config = builddir / "include/acconfig.h"
    if not config.is_file():
        raise RuntimeError("official Ceph CMake did not generate acconfig.h")
    sdk = check_config(config, builddir / "CMakeCache.txt") if check_config else None
    # Container copy can assign an older archive timestamp than an existing
    # cached object. Force only this owned wrapper source to be newer so the
    # claimed wrapper digest always corresponds to an actual fresh compile.
    units = json.loads((builddir / "compile_commands.json").read_text())
    if sum(item["file"] == str(wrapper) for item in units) != 1:
        raise RuntimeError("native compile database does not bind the exact wrapper")
    os.utime(wrapper, None)
    run(["cmake", "--build", str(builddir), "--target", build_target, "-j" + os.environ.get("CEPH_MSGR_BUILD_JOBS", str(jobs))], root, "native-encoder-compilation", environment)
    output = (pathlib.Path(tempfile.mkdtemp(prefix=output_name+"-", dir=root))
              if unique_output else root / output_name)
    environment["LD_LIBRARY_PATH"] = str(builddir / "lib") + ":" + prefix + "/lib64"
    binary = builddir / ("bin/" + build_target)
    loader = run(["ldd", str(binary)], root, "native-loader-audit", environment)
    common = next((line for line in loader.splitlines() if "libceph-common.so" in line), "")
    if "=> " + str(builddir / "lib") + "/" not in common:
        raise RuntimeError("native encoder is not loading its matching freshly compiled ceph-common: " + common)
    expected_machine = {"x86_64": 62, "aarch64": 183}.get(machine)
    for native in (binary, builddir / "lib/libceph-common.so.2"):
        header = native.read_bytes()[:20]
        if expected_machine is None or header[:6] != b"\x7fELF\x02\x01" or int.from_bytes(header[18:20], "little") != expected_machine:
            raise RuntimeError("native ELF architecture differs for " + str(native))
    return NativeBuild(archive, source_modules, config, builddir, binary, loader, output, environment, machine, compiler, sdk, observed)


def build(root, wrapper, build_target, output_name, status, *, driver, count=5,
          version=6, versions=None, decode=True, routing=False, message=False, run=command):
    built = build_sdk(root, wrapper, build_target, output_name, run=run, jobs=4 if RELEASE["family"] == "umbrella" else 2)
    output = built.output
    run([str(built.binary), str(output)], root, "native-direct-encoding", built.environment)
    fixtures = {}
    for front in sorted(output.glob("*.front.bin")):
        name = front.name[:-len(".front.bin")]
        data = (output / (name + ".data.bin")).read_bytes()
        header = (output / (name + ".header.bin")).read_bytes()
        metadata = json.loads((output / (name + ".native-header.json")).read_text())
        expected = versions.get(metadata["type"], version) if versions else version
        if len(header) != 41 or metadata["version"] != expected or metadata["front_len"] != front.stat().st_size or metadata["middle_len"] != 0 or metadata["data_len"] != len(data):
            raise RuntimeError("native header/envelope proof is incomplete for " + name)
        fixtures[name] = {"front_hex": front.read_bytes().hex(), "data_hex": data.hex(),
                          "front_bytes": front.stat().st_size, "data_bytes": len(data),
                          "header_hex": header.hex(), "header_bytes": len(header),
                          "native_header": metadata}
        if decode:
            fixtures[name]["decoded_operations"] = json.loads((output / (name + ".decoded-ops.json")).read_text())
        if message:
            fixtures[name]["decoded_message"] = json.loads((output / (name + ".decoded-message.json")).read_text())
        route = output / (name + ".decoded-routing.json")
        if routing or (versions and route.is_file()):
            fixtures[name]["decoded_routing"] = json.loads(route.read_text())
    if len(fixtures) != count:
        raise RuntimeError(f"expected {count} native vectors, received {len(fixtures)}")
    result = {**built.receipt(wrapper, driver),
              "native_payload_encoder_verified": True,
              "native_message_header_verified": True,
              "header_proof_scope": "native Message envelope settings and MessageFrame serialization of an explicit offline header2 projection; not ProtocolV2 live session execution",
              "offline_transport_inputs": {"sequence": 1, "ack_sequence": 3, "priority": "CEPH_MSG_PRIO_DEFAULT", "message_crc_flags": "MSG_CRC_ALL"},
              "status": status,
              "fixtures": fixtures}
    if wrapper.with_suffix(".py") != pathlib.Path(driver):
        result["launcher_sha256"] = digest(wrapper.with_suffix(".py"))
    if decode:
        result["native_payload_decoder_verified"] = True
    # The final stdout line remains the CLI receipt. In-process callers use the
    # returned object, so diagnostics never form part of their data contract.
    print(json.dumps(result), flush=True)
    return result


def main(driver, target, output, status, **options):
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-native", action="store_true", required=True)
    parser.add_argument("--work", type=pathlib.Path, required=True)
    parser.add_argument("--wrapper", type=pathlib.Path, required=True)
    args = parser.parse_args()
    build(args.work.resolve(), args.wrapper.resolve(), target, output, status, driver=driver, **options)


def build_role(root, wrapper, driver, target, output_name, *extra, audit=None, sources=()):
    """Run a fresh role or request encoder with a checked SDK and source set."""
    if wrapper.parent != pathlib.Path(driver).resolve().parent or wrapper.name != target + ".cc":
        raise RuntimeError("use the matching wrapper beside the native driver")
    if audit and platform.machine() != "x86_64":
        raise RuntimeError("the request oracle requires an amd64 SDK")
    if (root / output_name).exists():
        raise RuntimeError("use a fresh output directory; stale vectors must not be reused")
    checkout = root / ("ceph-" + COMMIT)
    before = {}

    def check(config, cache):
        if b"/* #undef HAVE_JAEGER */" not in config.read_bytes() or b"WITH_JAEGER:BOOL=OFF\n" not in cache.read_bytes():
            raise RuntimeError("official native SDK does not prove WITH_JAEGER=OFF")
        before.update(audit(root, checkout))

    built = build_sdk(root, wrapper, target, output_name, jobs=4, sources=sources,
                      check_config=check if audit else None)
    output = root / output_name
    command([str(built.binary), str(output), *map(str, extra)], root, target + "-encode", built.environment)
    result = built.receipt(wrapper, driver)
    result.pop("loader_audit")
    result.update(build_architecture=built.machine,
                  header_proof_scope="native Message envelope settings and MessageFrame serialization of an explicit offline header2 projection; not ProtocolV2 live session execution",
                  offline_transport_inputs={"sequence": 1, "ack_sequence": 3, "priority": "CEPH_MSG_PRIO_DEFAULT", "message_crc_flags": "MSG_CRC_ALL"})
    if audit:
        if audit(root, checkout) != before:
            raise RuntimeError("native source changed during build")
        result.update(source_files_sha256=before, native_message_header_verified=True,
                      native_payload_encoder_verified=True, native_payload_decoder_verified=True,
                      canonical_message_encode_verified=True,
                      compiler_binary_sha256=digest(pathlib.Path(built.compiler)),
                      cmake_cache_sha256=digest(built.builddir / "CMakeCache.txt"),
                      loader_audit=built.loader,
                      sdk_tracing=dict(cmake_option="WITH_JAEGER=OFF", have_jaeger=False))
    return result, output
