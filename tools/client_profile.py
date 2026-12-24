"""Run fixed synthetic traces in isolated processes on Linux or macOS."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile


GO_LISTING = (None, (".",))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--profiles", action="store_true", help="also sample CPU and synchronization")
    args = parser.parse_args()
    root = args.directory.resolve()
    root.mkdir(mode=0o700)
    env = dict(os.environ, GOWORK="off", GOMAXPROCS="2")
    for key in ("GOGC", "GOMEMLIMIT", "GODEBUG"):
        env.pop(key, None)

    def query(*cmd):
        return subprocess.check_output(cmd, env=env, text=True, timeout=30).strip()

    manifest = json.loads(query("go", "env", "-json", "GOOS", "GOARCH", "GOVERSION", "CGO_ENABLED", "GOFLAGS"))
    manifest["cpu"] = (query("sysctl", "-n", "machdep.cpu.brand_string") if manifest["GOOS"] == "darwin"
                       else next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                                  if line.startswith("model name")), manifest["GOARCH"]))
    manifest.update(commit=query("git", "rev-parse", "HEAD"), dirty=bool(query("git", "status", "--porcelain")),
                    GOMAXPROCS=2, timeout_s=120, profiling=args.profiles)
    with tempfile.TemporaryDirectory() as tmp:
        binary = str(Path(tmp) / "client.test")
        subprocess.run(["go", "test", "-mod=readonly", "-c", "-o", binary, "./client/osd"],
                       env=env, check=True, timeout=180)
        for mode in ("secure", "crc"):
            for label, settings in (("default", {}), ("gc50", {"GOGC": "50"}),
                                    ("limit", {"GOMEMLIMIT": "12MiB"})):
                target = root / f"{mode}-{label}"
                target.mkdir()
                (target / "environment.json").write_text(json.dumps(dict(manifest, settings=settings), indent=2))
                flags = []
                if args.profiles:
                    flags = ["-test.memprofilerate=65536", "-test.cpuprofile=cpu.pprof", "-test.mutexprofile=mutex.pprof",
                             "-test.blockprofile=block.pprof"]
                subprocess.run([binary, "-test.run=^$", "-test.bench=^BenchmarkClientLoad$",
                                "-test.benchtime=1x", "-test.timeout=120s", *flags],
                               cwd=target, check=True, timeout=130,
                               env=dict(env, **settings, CEPH_MSGR_LOAD_DIR=str(target), CEPH_MSGR_LOAD_TRANSPORT=mode))
                print(target.name, json.loads((target / "trace.json").read_text())["cleanup"], flush=True)


if __name__ == "__main__":
    main()
