import io
import pathlib
import struct
import tarfile
import tempfile
import unittest

import osd_ignore_cache_native_encoder as helpers
import osd_inventory_native_encoder as encoder


class InventoryNativeEncoderTests(unittest.TestCase):
    def test_model_opcodes_match_the_pinned_rados_values(self):
        # include/rados.h CEPH_OSD_OP_* values at the pinned Tentacle tag.
        catalog = {"isdirty": 0x121d, "undirty": 0x221c, "set-redirect": 0x2227,
                   "unset-manifest": 0x222a, "pgnls-filter": 0x1506,
                   "scrubls-objects": 0x1507, "scrubls-snapsets": 0x1507}
        self.assertEqual(set(encoder.SHAPES), set(encoder.MODEL))
        self.assertEqual(set(encoder.SHAPES), set(catalog))
        for shape, (code, _, _) in encoder.MODEL.items():
            self.assertEqual(code, catalog[shape], shape)

    def test_modes_and_pg_operations(self):
        for shape, (_, mode, pg) in encoder.MODEL.items():
            self.assertIn(mode, (encoder.READ, encoder.WRITE), shape)
            self.assertEqual(pg, shape.startswith(("pgnls", "scrubls")), shape)
            if pg:
                self.assertEqual(mode, encoder.READ, shape)
            identity = encoder.expected_identity(6, shape)
            self.assertEqual(bool(identity["flags"] & encoder.PGOP), pg, shape)
            self.assertEqual(identity["mtime_seconds"] != 0, mode == encoder.WRITE, shape)

    def test_features_omit_the_cache_pool_capability(self):
        self.assertEqual(set(encoder.FEATURES), {6, 8, 9})
        for features in encoder.FEATURES.values():
            self.assertFalse(features & (1 << 35))

    def test_inputless_operations_carry_no_union_or_input(self):
        for shape in ("isdirty", "undirty", "unset-manifest"):
            (op,) = encoder.expected_operations(shape)
            self.assertEqual((op["flags"], op["payload_len"], op["indata_hex"]), (0, 0, ""))
            self.assertEqual(bytes.fromhex(op["union_hex"]), bytes(28))

    def test_input_layouts(self):
        (redirect,) = encoder.expected_operations("set-redirect")
        union = bytes.fromhex(redirect["union_hex"])
        self.assertEqual(struct.unpack_from("<QQBI", union), (encoder.NOSNAP, 5, 0, 0))
        self.assertEqual(union[21:], bytes(7))
        self.assertEqual(redirect["payload_len"], len(bytes.fromhex(redirect["indata_hex"])))
        (listing,) = encoder.expected_operations("pgnls-filter")
        self.assertTrue(bytes.fromhex(listing["indata_hex"]).endswith(encoder.empty_cursor()))
        self.assertEqual(struct.unpack_from("<QI", bytes.fromhex(listing["union_hex"])), (2, 9))
        objects = bytes.fromhex(encoder.expected_operations("scrubls-objects")[0]["indata_hex"])
        snapsets = bytes.fromhex(encoder.expected_operations("scrubls-snapsets")[0]["indata_hex"])
        self.assertEqual((objects[10], snapsets[10]), (0, 1))
        self.assertEqual(objects[:2], b"\x01\x01")


class InventorySourceAuditTests(unittest.TestCase):
    """Cluster-free control of the archive audit on a synthetic cached checkout."""

    def checkout(self, root):
        prefix = "ceph-" + encoder.sdk.COMMIT
        with tarfile.open(root / "source.tar.gz", "w:gz") as archive:
            for relative in encoder.SOURCE_FILES:
                content = ("pinned " + relative + "\n").encode()
                info = tarfile.TarInfo(prefix + "/" + relative)
                info.size = len(content)
                archive.addfile(info, io.BytesIO(content))
                path = root / prefix / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)
        return root / prefix

    def test_source_set_extends_the_shared_set_with_the_out_of_line_producers(self):
        self.assertEqual(encoder.SOURCE_FILES[:len(helpers.SOURCE_FILES)], helpers.SOURCE_FILES)
        for relative in ("src/osdc/Objecter.cc", "src/common/scrub_types.cc",
                         "src/common/hobject.cc", "src/osd/osd_types.cc"):
            self.assertIn(relative, encoder.SOURCE_FILES)
        self.assertEqual(len(set(encoder.SOURCE_FILES)), len(encoder.SOURCE_FILES))

    def test_unchanged_checkout_is_hashed(self):
        with tempfile.TemporaryDirectory() as work:
            root = pathlib.Path(work)
            sources = encoder.original_sources(root, self.checkout(root))
            self.assertEqual(set(sources), set(encoder.SOURCE_FILES))

    def test_modified_or_missing_out_of_line_producer_is_refused(self):
        for relative in ("src/osdc/Objecter.cc", "src/common/scrub_types.cc"):
            for change in ("modify", "remove"):
                with self.subTest(relative=relative, change=change), tempfile.TemporaryDirectory() as work:
                    root = pathlib.Path(work)
                    path = self.checkout(root) / relative
                    if change == "modify":
                        path.write_bytes(path.read_bytes() + b"// cached edit\n")
                    else:
                        path.unlink()
                    with self.assertRaisesRegex(RuntimeError, "differs from official archive: " + relative):
                        encoder.original_sources(root, root / ("ceph-" + encoder.sdk.COMMIT))


if __name__ == "__main__":
    unittest.main()
