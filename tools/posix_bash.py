"""The Bash that shell-execution tests run, resolved and checked explicitly.

A test that runs a workflow's bash block must not depend on how the platform
happens to resolve a bare "bash". On Windows, CreateProcess searches the
system directory before PATH, and there "bash" is the WSL launcher
(System32\\bash.exe): with no installed distribution it prints a notice and
runs nothing. The tests therefore take an explicit executable from here,
together with the PATH its own utilities need, and the executable is probed
before use, so a launcher, a Linux bash reached through WSL or a missing
`date` is reported as such instead of as a failure of the block under test.

On Windows the candidates are MSYS bash executables (Git for Windows ships
one beside its coreutils in usr/bin): those on PATH outside the Windows
directory and the one beside the installed git. On POSIX it is the bash in
/usr/bin or /bin, run with PATH=/usr/bin:/bin as before.
"""
import os
from pathlib import Path
import shutil
import subprocess

POSIX_PATH = "/usr/bin:/bin"
# The probe a candidate must pass: Bash with [[ =~ ]] and arrays, a working
# `date +%s`, and (on Windows) a native MSYS/Cygwin runtime rather than WSL.
PROBE = 'printf "%s %s %s\\n" "${BASH_VERSINFO[0]}" "$(uname -s)" "$(date +%s)"'


class Bash:
    """One resolved Bash: its executable and the base environment to run it in."""

    def __init__(self, executable, path):
        self.executable = str(executable)
        self.path = path

    def env(self, **variables):
        """A minimal environment for the shell: its PATH and the given variables."""
        env = {"PATH": self.path}
        if os.name == "nt":
            # Windows processes (the MSYS runtime included) need these.
            for name in ("SYSTEMROOT", "WINDIR", "TEMP", "TMP"):
                if name in os.environ:
                    env[name] = os.environ[name]
        env.update(variables)
        return env

    def run(self, script, variables, flags=("-eo", "pipefail"), cwd=None):
        return subprocess.run([self.executable, "--noprofile", "--norc", *flags, "-c", script],
                              capture_output=True, text=True, env=self.env(**variables), cwd=cwd)


def windows_candidates():
    """MSYS bash executables to try on Windows, most specific first."""
    system = [Path(os.environ[name]).resolve() for name in ("SYSTEMROOT", "WINDIR") if name in os.environ]
    seen = []

    def add(path):
        path = Path(path)
        # Git's bin\bash.exe is a launcher; the shell and its coreutils live
        # in usr\bin beside it.
        if path.parent.name.lower() == "bin" and (path.parent.parent / "usr" / "bin" / path.name).is_file():
            path = path.parent.parent / "usr" / "bin" / path.name
        if not path.is_file():
            return
        resolved = path.resolve()
        if any(resolved == root or root in resolved.parents for root in system):
            return  # the WSL launcher or another system-directory shim
        if "windowsapps" in (part.lower() for part in resolved.parts):
            return  # a Store execution alias, which is also a WSL entry point
        if resolved not in seen:
            seen.append(resolved)

    for directory in os.environ.get("PATH", "").split(os.pathsep):
        if directory:
            add(Path(directory) / "bash.exe")
    git = shutil.which("git")
    if git:
        try:
            exec_path = subprocess.run([git, "--exec-path"], capture_output=True, text=True, timeout=30).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            exec_path = ""
        if exec_path:
            # <root>/mingw64/libexec/git-core
            root = Path(exec_path).parents[2]
            add(root / "usr" / "bin" / "bash.exe")
            add(root / "bin" / "bash.exe")
    for name in ("ProgramFiles", "ProgramW6432"):
        if name in os.environ:
            add(Path(os.environ[name]) / "Git" / "usr" / "bin" / "bash.exe")
    return seen


def probe(bash, windows=os.name == "nt"):
    """Why bash cannot run the tests' blocks, or None when it can."""
    try:
        result = bash.run(PROBE, {}, flags=())
    except (OSError, subprocess.SubprocessError) as error:
        return "%s: %s" % (bash.executable, error)
    fields = result.stdout.split()
    if result.returncode != 0 or len(fields) != 3:
        return "%s: probe exited %d with %r %r" % (bash.executable, result.returncode, result.stdout, result.stderr)
    version, system, now = fields
    if not version.isdigit() or int(version) < 3 or not now.isdigit():
        return "%s: unusable probe output %r" % (bash.executable, result.stdout)
    if windows and not system.upper().startswith(("MSYS", "MINGW", "CYGWIN")):
        return "%s: runs %s rather than a native Windows (MSYS) runtime" % (bash.executable, system)
    return None


def resolve(windows=os.name == "nt"):
    """The Bash to run shell blocks with; AssertionError names every rejected candidate."""
    if windows:
        candidates = [Bash(path, str(path.parent)) for path in windows_candidates()]
    else:
        found = shutil.which("bash", path=POSIX_PATH)
        candidates = [Bash(found, POSIX_PATH)] if found else []
    rejected = []
    for bash in candidates:
        reason = probe(bash, windows)
        if reason is None:
            return bash
        rejected.append(reason)
    raise AssertionError("no usable Bash for shell-execution tests (%s)"
                         % ("; ".join(rejected) if rejected else "no candidate found"))
