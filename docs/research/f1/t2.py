import os, sys, subprocess, mmap
S=sys.argv[1]; drop=sys.argv[2]=='drop'
f=S+'/mnt/t2.bin'
try: os.unlink(f)
except OSError: pass
fd=os.open(f,os.O_RDWR|os.O_CREAT,0o644); os.posix_fallocate(fd,0,1<<20); os.fsync(fd); subprocess.run(['sync'])
subprocess.run(f'dd if=/dev/zero of={S}/tm/ballast bs=1M 2>/dev/null; dd if=/dev/zero of={S}/tm/ballast2 bs=4k 2>/dev/null',shell=True)
OFF=512*1024
os.pwrite(fd,b'\xAB'*4096,OFF)
try: os.fdatasync(fd); print('fdatasync under fault OK (unexpected)')
except OSError as e: print('fdatasync under fault ERR',e.errno)
subprocess.run(f'rm -f {S}/tm/ballast {S}/tm/ballast2',shell=True)
os.close(fd); fd=os.open(f,os.O_RDWR)
if drop:
    os.posix_fadvise(fd,0,0,os.POSIX_FADV_DONTNEED)
    print('after DONTNEED buffered sees new data:', os.pread(fd,4096,OFF)==b'\xAB'*4096)
os.pwrite(fd,b'\xCD'*2048,OFF+2048)   # healthy device now: rewrite half of the same page
os.fdatasync(fd); print('second fdatasync OK')
b=os.pread(fd,4096,OFF); print('buffered:', b[:1].hex(), b[2048:2049].hex())
dfd=os.open(f,os.O_RDONLY|os.O_DIRECT); m=mmap.mmap(-1,4096); os.preadv(dfd,[m],OFF); print('direct:  ', bytes(m)[:1].hex(), bytes(m)[2048:2049].hex())
subprocess.run(f'filefrag -v {f} | sed -n 4,8p',shell=True)
