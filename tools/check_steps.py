"""Expose the commands behind a CI phase to workflow policy tests."""
from pathlib import Path
import re

SCRIPT = Path(__file__).with_name("check.sh")


def expand(step):
    source = SCRIPT.read_text(encoding="utf-8")
    for phase in re.findall(r"bash tools/check\.sh ([a-z-]+)", step):
        for choices, commands in re.findall(r"(?ms)^    ([a-z|-]+)\)\n(.*?)^        ;;", source):
            if phase in choices.split("|"):
                step += "\n" + commands
                break
        else:
            raise ValueError(f"unknown check phase {phase}")
    return step
