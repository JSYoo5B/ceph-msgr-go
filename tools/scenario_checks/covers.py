"""Every path a native test covers is a path of SPEC.md's environment scope.

A native test names the paths it gives native evidence for with
`//scenario:covers <path>` lines beside it (scenario_declarations.py). This
check reads the first column of the table under SPEC.md's "Final
test-environment scope" heading, the one reader of that table, and refuses a
declared path that is not one of its keys. Each native test must declare
at least one path or use exactly one `//native:no-path` marker. Coverage of
every path is optional here. Issues track gaps in individual paths.
"""
import re
from pathlib import Path

import scenario_declarations

SPEC = Path("SPEC.md")
HEADING = "## Final test-environment scope"


def spec_paths(text):
    """The keys of the environment scope table of SPEC.md text."""
    match = re.search(r"(?m)^%s\n" % re.escape(HEADING), text)
    if not match:
        raise ValueError("SPEC.md has no %r section" % HEADING)
    section = re.split(r"(?m)^#{2,3} ", text[match.end():], maxsplit=1)[0]
    rows = [line.strip().strip("|").split("|") for line in section.splitlines() if line.startswith("| ")]
    if len(rows) < 3:
        raise ValueError("SPEC.md: the environment scope table has no paths")
    return [row[0].strip() for row in rows[2:]]


def problems(paths, covers):
    known = set(paths)
    return ["%s: %s covers %r, which is not a path of SPEC.md's environment scope table (%s)"
            % (location, owner, path, ", ".join(paths))
            for owner, path, location in covers if path not in known]


def missing_paths(sources):
    """A fixture-only control can explicitly disclaim native path evidence."""
    for path, text in sources.items():
        suite = scenario_declarations.suite_of(path)
        if not suite or suite[2]:
            continue
        lines = text.splitlines()
        for index, line in enumerate(lines):
            match = scenario_declarations.TEST_FUNCTION.match(line)
            if not match or not suite[1].fullmatch(match[1]):
                continue
            start = index
            while start and lines[start - 1].startswith("//"):
                start -= 1
            doc = lines[start:index]
            covered = any(scenario_declarations.COVERS.fullmatch(item) for item in doc)
            if int(covered) + doc.count("//native:no-path") != 1:
                yield "%s:%d: %s requires //scenario:covers <path> or one //native:no-path" % (
                    path, index + 1, match[1])


def check(context):
    root = Path(context.root)
    try:
        paths = spec_paths((root / SPEC).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        return [str(error)]
    sources = scenario_declarations.tree_sources(root)
    return list(missing_paths(sources)) + problems(paths, scenario_declarations.coverage(sources))
