"""Keep download-artifact's digest checks and restore singleton directories."""
import os
from pathlib import Path
import subprocess
import sys


def collect(staging, destination, kind, run):
    # The pinned action flattens exactly one match, including pattern downloads.
    # Recover its actual name from Actions, never from the result under review.
    prefix = f"{kind}-{run}-"
    marker = "result.json" if kind == "scenario" else "platform-history.json"
    destination.mkdir(exist_ok=True)
    if (staging / marker).is_file():
        listing = subprocess.check_output([
            "gh", "api", "--paginate", f"repos/{{owner}}/{{repo}}/actions/runs/{run}/artifacts?per_page=100",
            "--jq", ".artifacts[].name"], text=True)
        names = [name for name in listing.splitlines() if name.startswith(prefix)]
        if len(names) != 1 or Path(names[0]).name != names[0]:
            raise ValueError(f"cannot identify single {kind} artifact")
        staging.rename(destination / names[0])
    elif staging.exists():
        for folder in staging.iterdir():
            if not folder.is_dir() or not folder.name.startswith(prefix):
                raise ValueError(f"unexpected {kind} download layout")
            folder.rename(destination / folder.name)


if __name__ == "__main__":
    kind, target = sys.argv[1:]
    root = Path(os.environ["RUNNER_TEMP"])
    collect(root / kind, root / target, kind, os.environ["GITHUB_RUN_ID"])
