import ctypes as C
from types import SimpleNamespace
import unittest

import librados_stat2


class Timespec(C.Structure):
    _fields_ = [("tv_sec", C.c_long), ("tv_nsec", C.c_long)]


def words(address, count):
    return C.cast(address, C.POINTER(C.c_size_t * count)).contents


class LibradosStat2Test(unittest.TestCase):
    def test_a_library_with_the_c_functions_is_unchanged(self):
        library = SimpleNamespace(rados_stat2="stat", rados_read_op_stat2="read")
        self.assertIs(librados_stat2.load(library), library)
        self.assertEqual(vars(library), {"rados_stat2": "stat", "rados_read_op_stat2": "read"})

    def test_quincy_gets_them_from_the_cxx_methods(self):
        seen = []

        @C.CFUNCTYPE(C.c_int, C.c_void_p, C.c_void_p, C.c_void_p, C.c_void_p)
        def ioctx_stat2(this, name, size, mtime):
            data, length = words(name, 2)
            seen.append((words(this, 1)[0], C.string_at(data, length)))
            C.cast(size, C.POINTER(C.c_uint64))[0] = 7
            C.cast(mtime, C.POINTER(Timespec))[0] = Timespec(11, 123456789)
            return -2

        @C.CFUNCTYPE(None, C.c_void_p, C.c_void_p, C.c_void_p, C.c_void_p)
        def read_stat2(this, size, mtime, result):
            seen.append(tuple(word for word in words(this, 2)))
            C.cast(result, C.POINTER(C.c_int))[0] = -5

        library = SimpleNamespace(**{librados_stat2.IOCTX_STAT2: ioctx_stat2, librados_stat2.READ_OP_STAT2: read_stat2})
        librados_stat2.load(library)
        # The oracles declare the types of every C function that they call.
        library.rados_stat2.argtypes, library.rados_stat2.restype = [C.c_void_p], C.c_int
        size, mtime, result = C.c_uint64(), Timespec(), C.c_int()
        name = b"object \x00 longer than the buffer of a short string"
        self.assertEqual(library.rados_stat2(C.c_void_p(4096), name, C.byref(size), C.byref(mtime)), -2)
        self.assertEqual((size.value, mtime.tv_sec, mtime.tv_nsec), (7, 11, 123456789))
        library.rados_read_op_stat2(8192, C.byref(size), C.byref(mtime), C.byref(result))
        self.assertEqual(result.value, -5)
        self.assertEqual(seen, [(4096, name), (0, 8192)])


if __name__ == "__main__":
    unittest.main()
