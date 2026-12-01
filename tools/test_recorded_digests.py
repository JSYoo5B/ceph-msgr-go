"""A file whose SHA-256 the repository records keeps its bytes on checkout.

Provenance records and fixture checks hash exact file bytes. A text file
without a byte-preserving attribute is converted to CRLF by a Windows
checkout (core.autocrlf), so its recorded digest no longer matches there.
This test reads the committed blobs (not the checkout, which may already be
converted), finds every text file whose digest another tracked file records,
and requires .gitattributes to keep its bytes: -text, or eol=lf.
"""
import hashlib
from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parent.parent
DIGEST = re.compile(rb"\b[0-9a-f]{64}\b")


def git(*args, data=None):
    return subprocess.run(["git", "-C", str(ROOT), *args], input=data, capture_output=True, check=True,
                          timeout=300).stdout


def committed_blobs():
    """{path: bytes} of the tracked files as the index records them."""
    entries = []
    for record in git("ls-files", "-s", "-z").split(b"\0"):
        if record:
            meta, path = record.split(b"\t", 1)
            mode, blob, _ = meta.split(b" ")
            if mode != b"120000":  # not a symbolic link
                entries.append((path.decode("utf-8"), blob.decode("ascii")))
    output = git("cat-file", "--batch", data="".join(blob + "\n" for _, blob in entries).encode("ascii"))
    blobs, offset = {}, 0
    for path, _ in entries:
        end = output.index(b"\n", offset)
        size = int(output[offset:end].split(b" ")[2])
        blobs[path] = output[end + 1:end + 1 + size]
        offset = end + 1 + size + 1
    return blobs


def recorded_text_files(blobs):
    """{path: [paths recording its digest]} for text files that contain a newline."""
    digests = {}
    for path, data in blobs.items():
        if b"\n" in data and b"\0" not in data:
            digests.setdefault(hashlib.sha256(data).hexdigest(), []).append(path)
    recorded = {}
    for path, data in blobs.items():
        for digest in set(DIGEST.findall(data)):
            for target in digests.get(digest.decode("ascii"), ()):
                recorded.setdefault(target, []).append(path)
    return recorded


def byte_preserving(paths):
    """The paths whose attributes keep their committed bytes on checkout."""
    output = git("check-attr", "-z", "text", "eol", "--", *paths).decode("utf-8").split("\0")
    attributes = {}
    for index in range(0, len(output) - 2, 3):
        attributes.setdefault(output[index], {})[output[index + 1]] = output[index + 2]
    return {path for path, values in attributes.items() if values.get("text") == "unset" or values.get("eol") == "lf"}


class RecordedDigestTests(unittest.TestCase):
    def test_every_file_with_a_recorded_digest_keeps_its_bytes_on_checkout(self):
        recorded = recorded_text_files(committed_blobs())
        self.assertIn(".github/scripts/fixtures/govulncheck-before-update.json", recorded)
        kept = byte_preserving(sorted(recorded))
        missing = ["%s (recorded in %s)" % (path, ", ".join(sorted(set(recorded[path]))))
                   for path in sorted(recorded) if path not in kept]
        self.assertEqual(missing, [], "add -text or eol=lf in .gitattributes for these files")

    def test_the_digest_search_finds_a_recorded_file(self):
        data = b"line one\nline two\n"
        blobs = {"fixture.json": data, "provenance.json": b'{"sha256": "%s"}\n' % hashlib.sha256(data).hexdigest().encode(),
                 "other.txt": b"unrelated\n"}
        self.assertEqual(recorded_text_files(blobs), {"fixture.json": ["provenance.json"]})


if __name__ == "__main__":
    unittest.main()
