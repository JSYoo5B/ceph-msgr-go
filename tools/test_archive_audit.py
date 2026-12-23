import hashlib
from pathlib import Path
import stat
import tempfile
import unittest
import zipfile

import archive_audit as audit
import diagnostics_probe


class ArchiveTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "bundle"
        self.archive = self.root.with_suffix(".zip")
        (self.root / audit.PREFIX).mkdir(parents=True)
        for name in audit.REPORTS:
            (self.root / name).write_text('{"complete":true}')
        (self.root / audit.CLEANUP).write_text('{"verdict":"verified"}')
        (self.root / audit.MANIFEST).write_text('{"image":"fixture"}')
        (self.root / "ceph-tests.log").write_text("example log")
        self.hashes = diagnostics_probe.hashes(self.root, "write")

    def pack(self):
        with zipfile.ZipFile(self.archive, "w") as archive:
            for path in self.root.rglob("*"):
                archive.write(path, path.relative_to(self.root))

    def test_matching_archive_and_directory(self):
        self.pack()
        for path in (self.archive, self.root):
            result = audit.audit(path, self.hashes, dict(test_result="failed", native_cleanup="leaked"))
            self.assertEqual(result["integrity"], "matched")
            self.assertEqual(result["producer"], "complete")
            self.assertEqual((result["cleanup"], result["result_cleanup"], result["test_result"]),
                             ("verified", "leaked", "failed"))

    def test_unlisted_inventory_cannot_supply_cleanup(self):
        self.hashes.pop(audit.CLEANUP)
        report = audit.audit(self.root, self.hashes)
        self.assertEqual(report["unexpected"], [audit.CLEANUP])
        self.assertEqual(report["cleanup"], "unknown")

    def test_partial_before_upload(self):
        path = self.root / audit.PREFIX / "provider-diagnostics.json"
        path.write_text('{"complete":false}')
        self.pack()
        result = audit.audit(self.archive, diagnostics_probe.hashes(self.root, "write"))
        self.assertEqual((result["producer"], result["integrity"]), ("partial", "matched"))
        result = audit.audit(self.archive, self.hashes)
        self.assertEqual((result["producer"], result["integrity"]), ("unknown", "different"))

    def test_missing_extra_tampered_and_invalid_metadata(self):
        (self.root / audit.CLEANUP).unlink()
        (self.root / "extra").touch()
        (self.root / "ceph-tests.log").write_text("changed")
        (self.root / audit.MANIFEST).write_bytes(b"{")
        self.hashes[audit.MANIFEST] = hashlib.sha256(b"{").hexdigest()
        self.pack()
        report = audit.audit(self.archive, self.hashes)
        self.assertEqual(report["missing"], [audit.CLEANUP])
        self.assertEqual(report["unexpected"], ["extra"])
        self.assertEqual(report["digest_mismatch"], ["ceph-tests.log"])
        self.assertEqual(report["unreadable"], [])
        self.assertEqual(report["invalid_metadata"], [audit.MANIFEST])
        self.assertEqual(report["integrity"], "different")
        self.assertEqual(report["cleanup"], "unknown")
        result = audit.audit(self.root)
        self.assertIsNone(result["missing"])
        self.assertEqual(result["test_result"], "unknown")

    def test_invalid_producer_metadata_does_not_change_byte_integrity(self):
        name = audit.PREFIX + "provider-diagnostics.json"
        for content in (b'{"complete":', b"null", b"{}", b"\xff"):
            (self.root / name).write_bytes(content)
            hashes = diagnostics_probe.hashes(self.root, "write")
            self.pack()
            for path in (self.archive, self.root):
                for expected, integrity in ((hashes, "matched"), (None, "unknown")):
                    report = audit.audit(path, expected)
                    self.assertEqual(report["integrity"], integrity)
                    self.assertEqual(report["invalid_metadata"], [name])
                    self.assertEqual(report["unreadable"], [])
                    self.assertEqual(report["producer"], "unknown")
                    self.assertEqual(report["cleanup"], "verified")

    def test_crc_and_truncated_zip(self):
        self.pack()
        data = self.archive.read_bytes()
        self.archive.write_bytes(data.replace(b"example log", b"changed log"))
        self.assertEqual(audit.audit(self.archive, self.hashes)["unreadable"], ["ceph-tests.log"])
        self.archive.write_bytes(data[:100])
        report = audit.audit(self.archive, self.hashes)
        self.assertEqual(report["unreadable"], ["."])
        self.assertIsNone(report["missing"])

    def test_unsafe(self):
        for name in ("../escape", "/absolute", "a/../../escape", "C:/other", r"..\escape"):
            with zipfile.ZipFile(self.archive, "w") as archive:
                archive.writestr(name, b"")
            with self.assertRaises(ValueError):
                audit.audit(self.archive)
            with self.assertRaises(ValueError):
                audit.audit(self.root, {name: "0" * 64})
        with zipfile.ZipFile(self.archive, "w") as archive:
            link = zipfile.ZipInfo("link")
            link.external_attr = stat.S_IFLNK << 16
            archive.writestr(link, b"../other")
        with self.assertRaises(ValueError):
            audit.audit(self.archive)
        (self.root / "link").symlink_to("..", target_is_directory=True)
        with self.assertRaises(ValueError):
            audit.audit(self.root)
