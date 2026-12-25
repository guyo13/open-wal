import ctypes, mmap, os, sys
libc = ctypes.CDLL(None, use_errno=True)
fd = os.open(sys.argv[1], os.O_RDONLY); n = os.fstat(fd).st_size
libc.mmap.restype = ctypes.c_void_p
libc.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_long]
a = libc.mmap(None, n, mmap.PROT_READ, mmap.MAP_SHARED, fd, 0)
pages = (n + 4095) // 4096; vec = (ctypes.c_ubyte * pages)()
libc.mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
assert libc.mincore(a, n, vec) == 0
print(sum(v & 1 for v in vec), "of", pages)
