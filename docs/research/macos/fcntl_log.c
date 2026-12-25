// DYLD interposer used on 2026-12-25 to verify audit finding F8 on macOS 15.7.5
// without root: logs every fcntl(F_FULLFSYNC) with the descriptor's path and
// kind, and every plain fsync(). Build and run:
//   clang -dynamiclib -o fcntl_log.dylib fcntl_log.c
//   WAL_SEGMENT_SIZE=4096 WAL_MAX_RECORD_SIZE=256 \
//   DYLD_INSERT_LIBRARIES=$PWD/fcntl_log.dylib \
//     target/debug/power_pull_workload <dir>/wal stdout 64 8 64
// Result at f190a8a's parent head (83a0c9c): FULLFSYNC on every .wal and on the
// WAL directory and its parent, rc=0, no PLAINFSYNC line. At 48b6c61 (before
// the fix): 4 PLAINFSYNC lines, all on directories.
#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <sys/param.h>
#include <sys/stat.h>
#include <unistd.h>

static int my_fcntl(int fd, int cmd, ...) {
    va_list ap;
    va_start(ap, cmd);
    void *arg = va_arg(ap, void *);
    va_end(ap);
    int rc = fcntl(fd, cmd, arg);
    if (cmd == F_FULLFSYNC) {
        char path[MAXPATHLEN] = "?";
        struct stat st;
        const char *kind = "?";
        fcntl(fd, F_GETPATH, path);
        if (fstat(fd, &st) == 0) kind = S_ISDIR(st.st_mode) ? "DIR" : (S_ISREG(st.st_mode) ? "FILE" : "OTHER");
        char buf[MAXPATHLEN + 128];
        int n = snprintf(buf, sizeof buf, "FULLFSYNC kind=%s rc=%d path=%s\n", kind, rc, path);
        write(2, buf, n);
    }
    return rc;
}

static int my_fsync(int fd) {
    char path[MAXPATHLEN] = "?";
    fcntl(fd, F_GETPATH, path);
    char buf[MAXPATHLEN + 64];
    int n = snprintf(buf, sizeof buf, "PLAINFSYNC path=%s\n", path);
    write(2, buf, n);
    return fsync(fd);
}

#define INTERPOSE(new, old) \
    __attribute__((used)) static struct { const void *n; const void *o; } _i_##old \
        __attribute__((section("__DATA,__interpose"))) = {(const void *)(unsigned long)&new, (const void *)(unsigned long)&old};

INTERPOSE(my_fcntl, fcntl)
INTERPOSE(my_fsync, fsync)
