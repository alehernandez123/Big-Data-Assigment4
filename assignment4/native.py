"""Validated NumPy storage and ctypes calls to explicit student C kernels.

NumPy is used for array storage only; multiplication is implemented in C loops.
"""
import ctypes
from functools import lru_cache
import os
from pathlib import Path
import shutil
import numpy as np

ROOT = Path(__file__).resolve().parents[1]
DLL_DIRECTORIES = []

def validate_pair(a, b, allow_row_block=False):
    for matrix in (a, b):
        if not isinstance(matrix, np.ndarray) or matrix.dtype != np.int32:
            raise ValueError("Matrices must be NumPy int32 arrays")
        if matrix.ndim != 2 or min(matrix.shape) < 1:
            raise ValueError("Matrices must be nonempty and two-dimensional")
        if np.any(matrix < 0) or np.any(matrix > 10):
            raise ValueError("Input entries must lie in [0,10]")
    n = b.shape[0]
    if b.shape != (n, n) or a.shape[1] != n:
        raise ValueError("Incompatible matrix dimensions")
    if not allow_row_block and a.shape != (n, n):
        raise ValueError("Square input matrices are required")
    if n > np.iinfo(np.int32).max // 100:
        raise ValueError("Size exceeds the safe int32 arithmetic bound")
    return np.ascontiguousarray(a), np.ascontiguousarray(b)

@lru_cache(maxsize=1)
def native_library():
    compiler = shutil.which("gcc")
    if os.name == "nt" and compiler:
        DLL_DIRECTORIES.append(os.add_dll_directory(str(Path(compiler).parent)))
    library_path = ROOT / "build/matrix_kernels.dll"
    if not library_path.is_file():
        raise FileNotFoundError("Run python experiments/build_native.py first")
    library = ctypes.CDLL(str(library_path))
    array = np.ctypeslib.ndpointer(dtype=np.int32, ndim=2, flags="C_CONTIGUOUS")
    library.multiply_basic.argtypes = [array, array, array, ctypes.c_int]
    library.multiply_basic.restype = None
    library.multiply_rows.argtypes = [array, array, array, ctypes.c_int, ctypes.c_int]
    library.multiply_rows.restype = None
    library.multiply_parallel.argtypes = [array, array, array, ctypes.c_int, ctypes.c_int]
    library.multiply_parallel.restype = ctypes.c_int
    return library

def multiply_basic(a, b):
    a, b = validate_pair(a, b)
    output = np.empty(a.shape, dtype=np.int32)
    native_library().multiply_basic(a, b, output, a.shape[0])
    return output

def multiply_rows(a, b):
    a, b = validate_pair(a, b, allow_row_block=True)
    output = np.empty(a.shape, dtype=np.int32)
    native_library().multiply_rows(a, b, output, a.shape[0], b.shape[0])
    return output

def multiply_parallel(a, b, threads):
    if isinstance(threads, bool) or not isinstance(threads, int) or threads < 1:
        raise ValueError("Thread count must be a positive integer")
    a, b = validate_pair(a, b)
    output = np.empty(a.shape, dtype=np.int32)
    actual = native_library().multiply_parallel(a, b, output, a.shape[0], threads)
    return output, actual
