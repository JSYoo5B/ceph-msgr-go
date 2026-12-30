"""Open the stock librados with the nanosecond stat of every supported release.

The C functions rados_stat2 and rados_read_op_stat2 came with Reef. The librados of
Quincy has the same stat only as the public C++ methods IoCtx::stat2 and
ObjectReadOperation::stat2, so load() calls these there. The C function rados_stat
is no substitute, because it drops the nanoseconds that the oracles compare.

Determined from v17.2.8 src/include/rados/librados.hpp and src/librados/librados_c.cc:
an IoCtx holds only the pointer that is a rados_ioctx_t in C, and an ObjectOperation
holds a rados_read_op_t behind its virtual table, which stat2 does not use.
"""
import ctypes as C

IOCTX_STAT2 = ("_ZN8librados7v14_2_05IoCtx5stat2ERKNSt7__cxx1112basic_string"
               "IcSt11char_traitsIcESaIcEEEPmP8timespec")
READ_OP_STAT2 = "_ZN8librados7v14_2_019ObjectReadOperation5stat2EPmP8timespecPi"


class String(C.Structure):
    """A std::string of libstdc++ that borrows its bytes. The callee only reads it."""
    _fields_ = [("data", C.c_char_p), ("size", C.c_size_t), ("capacity", C.c_size_t), ("unused", C.c_size_t)]


class ReadOperation(C.Structure):
    _fields_ = [("virtual_table", C.c_void_p), ("operation", C.c_void_p)]


def pointer(value):
    """A void pointer from what ctypes callers pass for one."""
    return value if isinstance(value, C.c_void_p) else C.c_void_p(value)


def load(library=None):
    lib = library if library is not None else C.CDLL("librados.so.2")
    if not hasattr(lib, "rados_stat2"):
        stat = getattr(lib, IOCTX_STAT2)
        stat.argtypes, stat.restype = [C.c_void_p] * 4, C.c_int

        def rados_stat2(ioctx, name, size, mtime):
            return stat(C.byref(pointer(ioctx)), C.byref(String(name, len(name), len(name), 0)), size, mtime)

        lib.rados_stat2 = rados_stat2
    if not hasattr(lib, "rados_read_op_stat2"):
        read_stat = getattr(lib, READ_OP_STAT2)
        read_stat.argtypes, read_stat.restype = [C.c_void_p] * 4, None

        def rados_read_op_stat2(operation, size, mtime, result):
            read_stat(C.byref(ReadOperation(None, pointer(operation))), size, mtime, result)

        lib.rados_read_op_stat2 = rados_read_op_stat2
    return lib
