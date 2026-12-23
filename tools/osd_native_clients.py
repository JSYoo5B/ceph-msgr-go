#!/usr/bin/env python3
"""Build, verify and name the cache entry of the four native OSD clients.

Five native OSD tests compare the Go client with an independent C++ client
built from the pinned Ceph source and linked against the fixture image's
librados. Each test skips unless its client is staged through a fixture input
(integration/fixture/assets.go, u64_xattr_oracle_assets.go,
writesame_oracle_assets.go):

  client                 wrapper (tools/)             fixture input
  writesame-oracle       osd_writesame_oracle.cc      CEPH_MSGR_TEST_WRITESAME_ORACLE
  u64-xattr-oracle       osd_u64_xattr_oracle.cc      CEPH_MSGR_TEST_U64_XATTR_ORACLE
  sparse-read-oracle     osd_sparse_read_oracle.cc    CEPH_MSGR_TEST_SPARSE_READ_ORACLE
  mapext-range-oracle    osd_mapext_range_oracle.cc   CEPH_MSGR_TEST_MAPEXT_ORACLE

The sparse-read client serves TestCephOSDSparseReadIntegration and
TestCephOSDSnapshotSparseReadIntegration; the other three serve one test each.
The native workflow stages all four for a row that sets osd_native_clients=1
(native-scenarios.yml), and the result gate requires a PASS of every one of
the five tests a job selects (tools/native_test_results.py).

  osd_native_clients.py build --work DIR --output DIR
      Inside an owned disposable container of the pinned image only. Runs the
      pinned preparation of the native encoder commands
      (osd_alloc_hint_native_encoder.build: development packages, the pinned
      source and submodule archives and Ceph's official CMake configuration)
      and stops after the configuration, because a client needs only the
      source headers, the generated acconfig.h and the image's librados, not
      the ceph-common library the encoder vectors link. Then
      build_sparse_read_oracle.build compiles and audits each client and
      writes <client> and <client>.proof.json to the output directory. The
      last stdout line is a JSON summary with the seconds of each stage.
  osd_native_clients.py verify --root ROOT --clients DIR
      The fixture's staging check of every client in DIR, against the
      wrappers of the checkout ROOT: a bounded ELF binary, a bounded proof of
      the pinned source commit and image, the binary's and the wrapper's
      SHA-256. A cached or downloaded client is used only after it passes.
  osd_native_clients.py key --root ROOT
      The cache entry of the clients built from ROOT, on $GITHUB_OUTPUT as
      key=osd-native-clients-v1-<RUNNER_OS>-<RUNNER_ARCH>-<hash>. The hash
      covers the wrappers and the build scripts, which pin the source commit
      and the image; another input means another entry.

Building runs no daemon and adds no product dependency.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

VERSION = "v1"
# (client file name, wrapper in tools/, fixture input variable)
CLIENTS = (
    ("writesame-oracle", "osd_writesame_oracle.cc", "CEPH_MSGR_TEST_WRITESAME_ORACLE"),
    ("u64-xattr-oracle", "osd_u64_xattr_oracle.cc", "CEPH_MSGR_TEST_U64_XATTR_ORACLE"),
    ("sparse-read-oracle", "osd_sparse_read_oracle.cc", "CEPH_MSGR_TEST_SPARSE_READ_ORACLE"),
    ("mapext-range-oracle", "osd_mapext_range_oracle.cc", "CEPH_MSGR_TEST_MAPEXT_ORACLE"),
)
# The build's own inputs besides the wrappers.
BUILD_SCRIPTS = ("osd_native_clients.py", "build_sparse_read_oracle.py", "osd_alloc_hint_native_encoder.py", "native_builder.py", "native_env.py", "ceph_releases.json")
# The pinned preparation stops after this step of the encoder build.
CONFIGURED = "native-cmake-configuration"
# The encoder target whose preparation the clients share: the one the
# encode-osd-writesame command adds to the same disposable checkout.
PREPARED_TARGET = "osd_writesame_native_encoder"
# The fixture's bounds (writesame_oracle_assets.go, assets.go).
BINARY_LIMIT = 32 << 20
PROOF_LIMIT = 128 << 10
ELF = b"\x7fELF"


class ClientError(ValueError):
    pass


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def pinned():
    """(source commit, image) the clients are built from."""
    import build_sparse_read_oracle as oracle
    return oracle.COMMIT, oracle.IMAGE


def cache_key(root, system, architecture):
    tools = Path(root) / "tools"
    digest = hashlib.sha256()
    for name in sorted({wrapper for _, wrapper, _ in CLIENTS} | set(BUILD_SCRIPTS)):
        digest.update(name.encode("utf-8") + b"\0" + sha256((tools / name).read_bytes()).encode("ascii") + b"\n")
    return "osd-native-clients-%s-%s-%s-%s" % (VERSION, system, architecture, digest.hexdigest()[:32])


def bounded(path, limit):
    with open(path, "rb") as source:
        data = source.read(limit + 1)
    if len(data) > limit:
        raise ClientError("%s exceeds %d bytes" % (path.name, limit))
    return data


def verify(root, clients):
    """The fixture's staging check of every client; raises ClientError."""
    commit, image = pinned()
    tools, clients = Path(root) / "tools", Path(clients)
    checked = {}
    for name, wrapper, _ in CLIENTS:
        try:
            binary = bounded(clients / name, BINARY_LIMIT)
            proof = json.loads(bounded(clients / (name + ".proof.json"), PROOF_LIMIT))
            source = (tools / wrapper).read_bytes()
        except (OSError, ValueError) as error:
            raise ClientError("%s: %s" % (name, error)) from None
        if len(binary) < 64 or binary[:4] != ELF:
            raise ClientError("%s is not a bounded ELF binary" % name)
        if not isinstance(proof, dict):
            raise ClientError("%s: the proof is not a JSON object" % name)
        expected = {"source_commit": commit, "image": image, "binary_sha256": sha256(binary),
                    "wrapper_sha256": sha256(source)}
        for field, value in expected.items():
            if proof.get(field) != value:
                raise ClientError("%s: proof %s is %r, not %r" % (name, field, proof.get(field), value))
        checked[name] = expected["binary_sha256"]
    return checked


# Leave ten minutes of the workflow step for source preparation, CMake,
# compilation, auditing and staging even on a slow package repository.
PACKAGE_SECONDS = 25 * 60


def install_packages(argv, cwd, env):
    # Keep the pinned package and repository selection from native_builder.
    # Record only the phase in CI, since mirror diagnostics can contain URLs.
    label = "development-packages"
    (cwd / "stage.txt").write_text(label + "\n")
    print("STEP " + label, flush=True)
    started = time.monotonic()
    command = [argv[0], "--setopt=max_parallel_downloads=10", *argv[1:]]
    env = dict(os.environ if env is None else env, LC_ALL="C", PYTHONUNBUFFERED="1")
    with (cwd / (label + ".log")).open("w+", errors="replace") as log:
        try:
            result = subprocess.run(command, cwd=cwd, env=env, stdout=log,
                                    stderr=subprocess.STDOUT, timeout=PACKAGE_SECONDS)
        except subprocess.TimeoutExpired:
            raise ClientError("development-packages timed out") from None
        finally:
            log.seek(0)
            phase = "no progress marker"
            for line in log:
                for marker in ("Dependencies resolved", "Downloading Packages", "Running transaction", "Complete!"):
                    if line.startswith(marker):
                        phase = marker
            print("development-packages: %ds, last phase: %s" % (time.monotonic() - started, phase), flush=True)
    if result.returncode:
        raise ClientError("development-packages exit=%d" % result.returncode)


def prepare(work, wrapper):
    """The pinned encoder preparation, stopped after Ceph's CMake configuration."""
    import osd_alloc_hint_native_encoder as encoder

    class Configured(Exception):
        pass

    run = encoder.command

    def until_configured(argv, cwd, label, env=None):
        if label == "development-packages":
            return install_packages(argv, cwd, env)
        output = run(argv, cwd, label, env)
        if label == CONFIGURED:
            raise Configured()
        return output

    encoder.command = until_configured
    try:
        encoder.build(work, wrapper, build_target=PREPARED_TARGET)
    except Configured:
        pass
    else:
        raise ClientError("the encoder preparation ended without the %s step" % CONFIGURED)
    finally:
        encoder.command = run


def build(work, output):
    import build_sparse_read_oracle as oracle
    tools = Path(__file__).resolve().parent
    work, output = Path(work).resolve(), Path(output).resolve()
    seconds = {}
    started = time.monotonic()
    prepare(work, tools / "osd_writesame_native_encoder.cc")
    seconds["preparation"] = round(time.monotonic() - started, 1)
    for name, wrapper, _ in CLIENTS:
        started = time.monotonic()
        oracle.build(source=work / ("ceph-" + oracle.COMMIT), builddir=work / "build", wrapper=tools / wrapper,
                     output=output / name, librados=Path("/usr/lib64/librados.so.2"), compiler=oracle.COMPILER)
        seconds[name] = round(time.monotonic() - started, 1)
    print(json.dumps({"clients": [name for name, _, _ in CLIENTS], "seconds": seconds}), flush=True)


def main(argv=None):
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    builder = sub.add_parser("build")
    builder.add_argument("--work", type=Path, required=True)
    builder.add_argument("--output", type=Path, required=True)
    checker = sub.add_parser("verify")
    checker.add_argument("--root", type=Path, default=Path("."))
    checker.add_argument("--clients", type=Path, required=True)
    locator = sub.add_parser("key")
    locator.add_argument("--root", type=Path, default=Path("."))
    args = parser.parse_args(argv)
    try:
        if args.command == "build":
            build(args.work, args.output)
        elif args.command == "verify":
            for name, digest in verify(args.root, args.clients).items():
                print("%s sha256 %s" % (name, digest))
        else:
            line = "key=%s\n" % cache_key(args.root, os.environ.get("RUNNER_OS", "local"),
                                          os.environ.get("RUNNER_ARCH", "local"))
            target = os.environ.get("GITHUB_OUTPUT")
            if target:
                with open(target, "a", encoding="utf-8") as out:
                    out.write(line)
            else:
                sys.stdout.write(line)
    except (ClientError, OSError) as error:
        print("osd_native_clients: %s" % error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
