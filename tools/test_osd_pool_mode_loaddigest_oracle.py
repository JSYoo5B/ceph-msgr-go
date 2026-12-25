import hashlib
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import osd_pool_oracle  # noqa: F401  (registers the mode modules)
import osd_pool_mode_loaddigest_oracle as loaddigest


class FakeRados:
    """The librados calls the mode uses, over a dictionary of objects."""

    def __init__(self, objects):
        self.objects, self.lib, self.native, self.destroyed = objects, self, self, 0

    def ioctx(self, cluster, pool):
        self.pool = pool
        return self

    def check(self, code):
        if code < 0:
            raise RuntimeError("native error %d" % code)

    def rados_read(self, io, name, buffer, size, offset):
        if name not in self.objects:
            return -2
        # Short reads are legal; the mode continues at the returned length.
        data = self.objects[name][offset:offset + min(size, 700 << 10)]
        buffer[:len(data)] = data
        return len(data)

    def rados_ioctx_destroy(self, io):
        self.destroyed += 1


class LoadDigest(unittest.TestCase):
    def run_mode(self, store, **request):
        self.rados = FakeRados(store)
        return loaddigest.mode_loaddigest(self.rados, None, request, None)

    def test_hashes_whole_objects_in_request_order(self):
        a, b = b"a" * (3 << 20), bytes(range(256)) * (12 << 10)
        result = self.run_mode({b"a": a, b"b": b}, objects=["b", "a"], size=3 << 20)
        self.assertEqual(result, {"pool": "ceph-msgr-owned-pool-1",
                                  "sha256": [hashlib.sha256(b).hexdigest(), hashlib.sha256(a).hexdigest()]})
        self.assertEqual((self.rados.pool, self.rados.destroyed), ("ceph-msgr-owned-pool-1", 1))

    def test_refuses_another_length_and_a_missing_object(self):
        for objects in ({b"a": b"x" * 4095}, {b"a": b"x" * 4097}, {}):
            with self.subTest(objects=len(objects.get(b"a", b""))), self.assertRaises(RuntimeError):
                self.run_mode(objects, objects=["a"], size=4096)
            self.assertEqual(self.rados.destroyed, 1)

    def test_refuses_unbounded_requests(self):
        for request in ({"objects": [], "size": 1}, {"objects": ["a"] * 33, "size": 1}, {"objects": "a", "size": 1},
                        {"objects": ["a"], "size": 0}, {"objects": ["a"], "size": (4 << 20) + 1},
                        {"objects": ["a"], "size": True}, {"objects": ["a"]}, {"objects": ["a"], "size": 1, "slot": 2}):
            with self.subTest(request=str(request)[:60]), self.assertRaises(ValueError):
                self.run_mode({}, **request)


if __name__ == "__main__":
    unittest.main()
