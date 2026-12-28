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
    listing = subprocess.check_output([
        "gh", "api", "--paginate", f"repos/{{owner}}/{{repo}}/actions/runs/{run}/artifacts?per_page=100",
        "--jq", ".artifacts[] | select(.expired | not) | .name"], text=True).splitlines()
    names = [name for name in listing if name.startswith(prefix)]
    if (staging / marker).is_file():
        if len(names) != 1 or Path(names[0]).name != names[0]:
            raise ValueError(f"cannot identify single {kind} artifact")
        staging.rename(destination / names[0])
    else:
        folders = list(staging.iterdir()) if staging.exists() else []
        # The action lists at most 1000 artifacts of a run and does not warn.
        missing = sorted(set(names) - {folder.name for folder in folders})
        if missing:
            raise ValueError(f"incomplete artifact download: {len(missing)} of {len(names)} {kind} artifacts missing, "
                             f"first {missing[0]}. The run has {len(listing)} artifacts and the action lists at most 1000")
        for folder in folders:
            if not folder.is_dir() or not folder.name.startswith(prefix):
                raise ValueError(f"unexpected {kind} download layout")
            folder.rename(destination / folder.name)


if __name__ == "__main__":
    kind, target = sys.argv[1:]
    root = Path(os.environ["RUNNER_TEMP"])
    collect(root / kind, root / target, kind, os.environ["GITHUB_RUN_ID"])
