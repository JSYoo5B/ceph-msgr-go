"""Verify the Linux amd64 release archive before executing any of its contents."""
import hashlib
import http.client
import json
import os
from pathlib import Path
import platform
import re
import shutil
import socket
import ssl
import subprocess
import tarfile
import time
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

PIN = Path(__file__).resolve().parents[2] / "tools/quality/lintcalibration/tools.json"


def download(url, archive):
    for delay in (1, 2, 4, None):
        try:
            with urlopen(url, timeout=45) as response, archive.open("wb") as output:
                shutil.copyfileobj(response, output)
                length = response.headers.get("Content-Length")
                if length and output.tell() != int(length):
                    raise http.client.IncompleteRead(b"")
            return
        except (HTTPError, URLError, ConnectionError, TimeoutError, http.client.IncompleteRead) as exc:
            if isinstance(exc, HTTPError):
                exc.close()
                if exc.code != 429 and not 500 <= exc.code < 600:
                    raise
            elif isinstance(exc, URLError) and not isinstance(
                exc.reason, (ConnectionError, TimeoutError, socket.gaierror, ssl.SSLEOFError)
            ):
                raise
            if delay is None:
                raise
            print(f"Linter download failed ({exc}), retrying in {delay}s", flush=True)
            time.sleep(delay)


def install(temp, pin):
    version, digest = pin["version"], pin["sha256"]
    if not re.fullmatch(r"\d+\.\d+\.\d+", version) or not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("invalid golangci-lint pin")
    release = f"golangci-lint-{version}-linux-amd64"
    archive = temp / "golangci-lint.tar.gz"
    if not archive.exists():
        download(f"https://github.com/golangci/golangci-lint/releases/download/v{version}/{release}.tar.gz", archive)
    with archive.open("rb") as stream:
        checksum = hashlib.sha256()
        for block in iter(lambda: stream.read(1 << 20), b""):
            checksum.update(block)
        if checksum.hexdigest() != digest:
            raise ValueError("golangci-lint archive SHA-256 mismatch")
        stream.seek(0)
        directory = temp / "golangci-bin"
        directory.mkdir(exist_ok=True)
        binary = directory / "golangci-lint"
        with tarfile.open(fileobj=stream, mode="r:gz") as package:
            entry = package.getmember(f"{release}/golangci-lint")
            if not entry.isfile():
                raise ValueError("expected a regular golangci-lint binary")
            with package.extractfile(entry) as source, binary.open("wb") as output:
                shutil.copyfileobj(source, output)
    binary.chmod(0o755)
    reported = subprocess.check_output([str(binary), "--version"], text=True, timeout=15)
    if not re.match(r"golangci-lint has version v?" + re.escape(version) + r"(?:\s|$)", reported):
        raise ValueError("golangci-lint binary version mismatch")
    print(reported.strip())
    return directory


if __name__ == "__main__":
    if platform.system() != "Linux" or platform.machine() != "x86_64":
        raise SystemExit("the pinned linter requires Linux amd64")
    installed = install(Path(os.environ["RUNNER_TEMP"]), json.loads(PIN.read_text())["golangci-lint"])
    with open(os.environ["GITHUB_PATH"], "a", encoding="utf-8") as path:
        print(installed, file=path)
