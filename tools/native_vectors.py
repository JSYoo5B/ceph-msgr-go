"""List, audit and replay native suites declared by their testdata receipts."""
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

import native_builder as sdk
import native_env

TOOLS = Path(__file__).resolve().parent
ROOT = TOOLS.parent
PARTS = ("header", "front", "middle", "data", "extra", "structure", "bytes")
RANDOM = ("exchange-aes", "exchange-aes256k", "exchanges", "refusals")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def receipt_digest(proof):
    # Cover nested native decoder verdicts and build hashes independently
    # of whitespace and key order, including older producer-specific fields.
    return digest(canonical({k: v for k, v in proof.items() if k != "receipt_sha256"}))


def read_vector(path):
    return bytes.fromhex(path.read_text()) if path.suffix == ".hex" else path.read_bytes()


def segments(proof, directory=None):
    """Yield the same keys for inline encoder output and externalized test data."""
    for name, fixture in proof.get("digests", proof.get("fixtures", {})).items():
        if isinstance(fixture, str):
            yield name, bytes.fromhex(fixture), None
            continue
        found = False
        for part in PARTS:
            key = name + "." + part
            field = part + "_hex"
            checksum = fixture.get(part + "_sha256")
            path = None
            if field in fixture:
                data = bytes.fromhex(fixture[field])
            elif directory and (checksum or part + "_bytes" in fixture):
                path = directory / (key + ".hex")
                if not path.exists() and checksum is None:
                    continue
                data = read_vector(path)
            else:
                continue
            if checksum is not None and digest(data) != checksum:
                raise ValueError(key + " digest differs")
            if len(data) != fixture.get(part + "_bytes", len(data)):
                raise ValueError(key + " size differs")
            yield key, data, path
            found = True
        if not found:
            # Exchanges include the verifier verdict and nonce as well as bytes.
            for sub, value in fixture.items():
                key = name + "/" + sub
                if name == "messages":
                    if len(value) != 4:
                        raise ValueError(f"{key} incomplete message")
                    for part, raw in zip(PARTS[:4], value):
                        yield key + "." + part, bytes.fromhex(raw), None
                elif name in ("frames", "plaintexts"):
                    yield key, bytes.fromhex(value), None
                else:
                    yield key, canonical(value), None
    for name, data in proof.get("structures", {}).items():
        yield "structures/" + name, bytes.fromhex(data), None
    for name in proof.get("files", []):
        path = directory / name
        yield name, read_vector(path), path


def check_receipt(path, proof):
    pin = sdk.PRODUCERS[proof["producer"]]
    if (proof["ceph_release"], proof["ceph_commit"], proof["image"]) != (
            pin["family"], pin["commit"], pin["image"]):
        raise ValueError(f"{path} release differs from producer")
    if "ceph_version" in proof and proof["ceph_version"] != pin["version"] and not native_env.reports_release(proof["ceph_version"], pin):
        raise ValueError(f"{path} reported another version")
    if path.parent.name in native_env.RELEASES and path.parent.name != pin["family"]:
        raise ValueError(f"{path} in foreign release directory")
    hashes = {}
    owned = set()
    for key, data, source in segments(proof, path.parent):
        if key in hashes:
            raise ValueError(f"{path} duplicate {key}")
        hashes[key] = digest(data)
        if source:
            if source.parent != path.parent or not source.is_file():
                raise ValueError(f"{path} invalid segment {source}")
            owned.add(source)
    if not hashes or hashes != proof["segments_sha256"]:
        raise ValueError(f"{path} segment inventory or digest differs")
    return owned


def check_inputs(proof, driver, archived):
    """The retained source fingerprints are independent of today's source tree."""
    modules = proof["pinned_submodules"]
    if {k: (v["repository"], v["commit"]) for k, v in modules.items()} != sdk.GITLINKS_BY_COMMIT[proof["ceph_commit"]]:
        raise ValueError(f"{driver} unexpected gitlinks")
    expected = dict(proof["bootstrap_sources_sha256"])
    if set(expected) != {"native_builder.py", "native_env.py", "native_features.h", "native_features.py"}:
        raise ValueError(f"{driver} incomplete SDK inputs")
    expected[driver.with_suffix(".cc").name] = proof["wrapper_sha256"]
    launcher = proof.get("launcher_sha256", proof["build_driver_sha256"])
    expected[driver.name] = launcher
    if proof["build_driver_sha256"] != launcher:
        expected["osd_alloc_hint_native_encoder.py"] = proof["build_driver_sha256"]
    if "bootstrap_driver_sha256" in proof:
        expected["osd_alloc_hint_native_encoder.py"] = proof["bootstrap_driver_sha256"]
    if not archived:
        includes = driver.with_suffix(".cc").read_text()
        vector = '#include "native_vector.h"' in includes
        if vector != ("vector_header_sha256" in proof) or (
                vector or '#include "native_bytes.h"' in includes) != ("bytes_header_sha256" in proof):
            raise ValueError(f"{driver} unexpected shared encoder headers")
    if "vector_header_sha256" in proof:
        expected["native_vector.h"] = proof["vector_header_sha256"]
    if "bytes_header_sha256" in proof:
        expected["native_bytes.h"] = proof["bytes_header_sha256"]
    for file, value in expected.items():
        if value not in archived.get(file, {}).values() and value != sdk.digest(TOOLS / file):
            raise ValueError(f"{driver} unknown input {file}")


def inventory(root=ROOT):
    archived = json.loads((TOOLS / "retained_inputs.json").read_text())
    suites, owned, files = {}, set(), set()
    for path in sorted(root.glob("**/testdata/**/*")):
        if path.suffix in (".hex", ".bin"):
            files.add(path)
        if path.suffix != ".json":
            continue
        proof = json.loads(path.read_bytes())
        if not isinstance(proof, dict) or not ({"ceph_commit", "fixtures", "suite"} & proof.keys()):
            continue
        key = proof["suite"], proof["producer"]
        if key in suites:
            raise ValueError(f"duplicate suite {key}")
        suites[key] = path
        paths = check_receipt(path, proof)
        if receipt_digest(proof) != proof["receipt_sha256"]:
            raise ValueError(f"{path} receipt digest differs")
        if owned & paths:
            raise ValueError(f"duplicate owners {owned & paths}")
        owned.update(paths)
        if proof.get("kind", "encoder") not in {"encoder", "capture", "decoder", "projection"}:
            raise ValueError(f"{path} unknown evidence kind")
        if proof.get("kind", "encoder") == "encoder":
            driver = TOOLS / (key[0] + "_native_encoder.py")
            if not driver.is_file() or not driver.with_suffix(".cc").is_file():
                raise ValueError(f"missing producer {key}")
            check_inputs(proof, driver, archived)
            for other, record in proof.get("comparisons", {}).items():
                if (key[0], other) in suites:
                    raise ValueError(f"duplicate comparison {key[0]} {other}")
                check_receipt(path, dict(record, producer=other, fixtures=proof["fixtures"]))
                check_inputs(record, driver, archived)
                suites[key[0], other] = path
    if files != owned:
        raise ValueError(f"unclaimed vector files {files ^ owned}")
    return suites


def compare(expected, actual):
    if not expected or not actual:
        raise ValueError("missing vectors")
    for key in sorted(expected.keys() | actual.keys()):
        if key not in actual or key not in expected:
            raise ValueError(f"missing or extra segment {key}")
        a, b = expected[key], actual[key]
        if a != b:
            at = next((i for i in range(min(len(a), len(b))) if a[i] != b[i]), min(len(a), len(b)))
            raise ValueError(f"{key} byte {at}, expected {a[at:at+8].hex()} ({len(a)}), got {b[at:at+8].hex()} ({len(b)})")


def replay(suite, producer, work):
    pin = sdk.PRODUCERS[producer]
    driver = suite + "_native_encoder.py"
    # Query argparse instead of parsing launcher source or maintaining a
    # second list of historical command signatures.
    source = subprocess.check_output(["python3", str(TOOLS / driver), "--help"], text=True,
                                     env=dict(os.environ, CEPH_MSGR_NATIVE_CEPH=producer))
    args = ["--work", "/work"]
    if "--wrapper" in source:
        args += ["--wrapper", "/tools/" + driver[:-3] + ".cc"]
    if "--build-native" in source:
        args.append("--build-native")
    if "--oracle" in source:
        subprocess.run(["go", "test", "-c", "-o", work / "oracle", "./internal/cephx"],
                       env=dict(os.environ, CGO_ENABLED="0"), cwd=ROOT, check=True)
        args += ["--oracle", "/input/oracle"]
    command = ["docker", "run", "--rm", "-v", f"{TOOLS}:/source:ro", "-v", f"{work}:/input:ro",
               "-e", f"CEPH_MSGR_NATIVE_CEPH={producer}", "-e", "CEPH_MSGR_BUILD_JOBS=4",
               "--entrypoint", "sh", pin["image"], "-ec",
               'cp -R /source /tools; cp /tools/*_oracle.cc /tmp/; exec python3 "/tools/$0" "$@"',
               driver, *args]
    print(f"Rebuilding {suite} on {pin['version']}", flush=True)
    started = time.monotonic()
    result = subprocess.run(command, stdout=subprocess.PIPE)
    print(f"{suite} {producer} elapsed {time.monotonic() - started:.1f}s", flush=True)
    if result.returncode:
        raise RuntimeError(result.stdout[-3000:].decode(errors="replace"))
    proof = next(json.loads(line) for line in reversed(result.stdout.splitlines())
                 if line.startswith(b"{") and b'"ceph_commit"' in line)
    if (proof["ceph_commit"] != pin["commit"] or proof["image"] != pin["image"]
            or not native_env.reports_release(proof["ceph_version"], pin)):
        raise ValueError("wrong producer")
    check_inputs(proof, TOOLS / driver, {})
    return proof


def stable_segments(proof, directory=None):
    """Compare also the fixed inputs and verdicts of randomized exchanges."""
    stable = {key: data for key, data, _ in segments(proof, directory) if key.split("/")[0] not in RANDOM}
    for name, fixture in proof.get("fixtures", {}).items():
        if name in ("refusals", "exchanges"):
            for case, steps in fixture.items():
                stable[name + "/" + case] = canonical([step["native"] for step in steps])
        elif name in ("exchange-aes", "exchange-aes256k"):
            for field in ("service_key", "session_key"):
                stable[name + "/" + field] = bytes.fromhex(fixture[field])
    return stable


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["list", "check", "compare", "rotate"])
    parser.add_argument("suite", nargs="?")
    parser.add_argument("producer", nargs="?")
    args = parser.parse_args()
    suites = inventory()
    if args.command == "rotate":
        choices = sorted(key for key, path in suites.items()
                         if json.loads(path.read_bytes()).get("kind", "encoder") == "encoder")
        args.suite, args.producer = choices[(datetime.date.today().toordinal() // 7) % len(choices)]
    if args.command == "check":
        if args.suite and (args.suite, args.producer) not in suites:
            parser.error("missing vectors for this suite and producer")
        print(f"Verified {len(set(suites.values()))} receipts and {len(suites)} suite/producer pairs")
    elif args.command == "list":
        for (name, producer), path in sorted(suites.items()):
            kind = json.loads(path.read_bytes()).get("kind", "encoder")
            print("compare" if kind == "encoder" else "check", name, producer, path.relative_to(ROOT))
    else:
        path = suites.get((args.suite, args.producer))
        if not path:
            parser.error("missing vectors for this suite and producer")
        proof = json.loads(path.read_bytes())
        if proof.get("kind", "encoder") != "encoder":
            parser.error("capture or decoder evidence has no C++ encoder")
        with tempfile.TemporaryDirectory() as tmp:
            fresh = replay(args.suite, args.producer, Path(tmp))
        compare(stable_segments(proof, path.parent), stable_segments(fresh))
        print("Matched deterministic segments and checked native exchange verdicts.")


if __name__ == "__main__":
    main()
