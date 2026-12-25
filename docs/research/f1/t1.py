import os, sys, subprocess
S=sys.argv[1]; mode=sys.argv[2]
f=S+'/mnt/t1.bin'
fd=os.open(f,os.O_RDWR|os.O_CREAT,0o644)
if mode=='falloc': os.posix_fallocate(fd,0,1<<20)
else: os.ftruncate(fd,1<<20)
os.fsync(fd); subprocess.run(['sync'])
subprocess.run(f'dd if=/dev/zero of={S}/tm/ballast bs=1M 2>/dev/null; dd if=/dev/zero of={S}/tm/ballast2 bs=4k 2>/dev/null; df -k {S}/tm | tail -1',shell=True)
os.pwrite(fd,b'\xAB'*8192,512*1024)
for i in range(2):
    try: os.fdatasync(fd); print('fdatasync',i,'OK')
    except OSError as e: print('fdatasync',i,'ERR',e)
fd2=os.open(f,os.O_RDWR)
try: os.fdatasync(fd2); print('new fd fdatasync OK')
except OSError as e: print('new fd fdatasync ERR',e)
subprocess.run(f'rm -f {S}/tm/ballast {S}/tm/ballast2',shell=True)
b=os.pread(fd,8192,512*1024); print('buffered read new data:', b==b'\xAB'*8192)
dfd=os.open(f,os.O_RDONLY|os.O_DIRECT)
import mmap; m=mmap.mmap(-1,8192); n=os.preadv(dfd,[m],512*1024); print('direct read new data:', bytes(m)==b'\xAB'*8192, bytes(m)[:4])
