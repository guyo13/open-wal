/*
 * rm7b_preload.c — the RM7b fault shim (kickoff J; replica spec §15.8.1).
 * Test-only. Loaded with LD_PRELOAD into repl_primary / repl_replica.
 *
 * It wraps libc `fdatasync` ONLY. On Linux the WAL's data syncs go through it;
 * directory fsyncs are raw syscalls and are not seen. Only descriptors whose
 * /proc/self/fd/<fd> link ends in ".wal" are considered (the primary's ledger
 * is synced with fdatasync too and must not count). Per process it keeps one
 * count per segment file name and one global count.
 *
 *   RM7B_SHIM=<mode>@<target>     RM7B_MARKER=<path>
 *
 * Modes:
 *   hold        write the marker, then block forever WITHOUT syncing
 *   eio         write the marker, return EIO WITHOUT syncing
 *   delay:<ms>  sleep, then sync
 * `hold` and `eio` fire once per process.
 *
 * Targets:
 *   path:<file name>:<k>  the k-th fdatasync of this process on that segment
 *                         file (k >= 1). For a segment created by this process
 *                         k = 1 is its creation sync and k = 2 its first data
 *                         sync; for a segment that existed at process start
 *                         k = 1 is the open-time sync.
 *   all                   (delay only) every .wal sync except each file's
 *                         first in this process.
 *
 * The marker is written by tmp + rename:
 *   mode=<hold|eio> file=<name> count=<k> global=<g>
 *
 * An unparseable RM7B_SHIM makes every fdatasync on a .wal file abort(): a
 * mis-armed shim must never look like a run without a fault.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

enum mode { M_OFF, M_HOLD, M_EIO, M_DELAY, M_BAD };

#define MAX_FILES 4096
#define NAME_LEN 40

static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
static int parsed;
static enum mode mode = M_OFF;
static long delay_ms;
static int target_all;
static char target_name[NAME_LEN];
static unsigned long target_k;
static int fired;
static unsigned long global_count;
static struct {
    char name[NAME_LEN];
    unsigned long n;
} files[MAX_FILES];
static int nfiles;

static int (*real_fdatasync)(int);

static void parse(void) {
    parsed = 1;
    const char *s = getenv("RM7B_SHIM");
    if (!s || !*s) {
        mode = M_OFF;
        return;
    }
    const char *at = strchr(s, '@');
    if (!at) {
        mode = M_BAD;
        return;
    }
    size_t ml = (size_t)(at - s);
    if (ml == 4 && !strncmp(s, "hold", 4)) {
        mode = M_HOLD;
    } else if (ml == 3 && !strncmp(s, "eio", 3)) {
        mode = M_EIO;
    } else if (ml > 6 && !strncmp(s, "delay:", 6)) {
        char *end;
        delay_ms = strtol(s + 6, &end, 10);
        mode = (end == at && delay_ms >= 0) ? M_DELAY : M_BAD;
    } else {
        mode = M_BAD;
    }
    const char *t = at + 1;
    if (!strcmp(t, "all")) {
        target_all = 1;
        if (mode != M_DELAY) mode = M_BAD;
    } else if (!strncmp(t, "path:", 5)) {
        const char *name = t + 5;
        const char *colon = strrchr(name, ':');
        if (!colon || colon == name || (size_t)(colon - name) >= NAME_LEN) {
            mode = M_BAD;
            return;
        }
        memcpy(target_name, name, (size_t)(colon - name));
        target_name[colon - name] = 0;
        char *end;
        target_k = strtoul(colon + 1, &end, 10);
        if (*end || target_k == 0) mode = M_BAD;
    } else {
        mode = M_BAD;
    }
}

/* The base name of fd's file if it ends in ".wal"; 0 otherwise. */
static int wal_name(int fd, char *out) {
    char link[64], path[4096];
    snprintf(link, sizeof link, "/proc/self/fd/%d", fd);
    ssize_t n = readlink(link, path, sizeof path - 1);
    if (n < 4) return 0;
    path[n] = 0;
    if (strcmp(path + n - 4, ".wal")) return 0;
    const char *base = strrchr(path, '/');
    base = base ? base + 1 : path;
    if (strlen(base) >= NAME_LEN) return 0;
    strcpy(out, base);
    return 1;
}

static void write_marker(const char *m, const char *name, unsigned long k, unsigned long g) {
    const char *path = getenv("RM7B_MARKER");
    if (!path || !*path) abort();
    char tmp[4096], line[256];
    snprintf(tmp, sizeof tmp, "%s.tmp", path);
    int n = snprintf(line, sizeof line, "mode=%s file=%s count=%lu global=%lu\n", m, name, k, g);
    int fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0 || write(fd, line, (size_t)n) != n || close(fd) != 0 || rename(tmp, path) != 0)
        abort();
}

int fdatasync(int fd) {
    if (!real_fdatasync) real_fdatasync = (int (*)(int))dlsym(RTLD_NEXT, "fdatasync");
    char name[NAME_LEN];
    if (!wal_name(fd, name)) return real_fdatasync(fd);

    pthread_mutex_lock(&lock);
    if (!parsed) parse();
    if (mode == M_BAD) abort();
    unsigned long g = ++global_count;
    unsigned long k = 0;
    int i;
    for (i = 0; i < nfiles; i++)
        if (!strcmp(files[i].name, name)) break;
    if (i == nfiles) {
        if (nfiles < MAX_FILES) {
            strcpy(files[nfiles].name, name);
            files[nfiles].n = 0;
            nfiles++;
        } else {
            i = -1; /* table full: treated as "not a first sync", never a target */
        }
    }
    if (i >= 0) k = ++files[i].n;
    int hit = 0;
    if ((mode == M_HOLD || mode == M_EIO) && !fired && i >= 0 && !strcmp(name, target_name) &&
        k == target_k) {
        fired = 1;
        hit = 1;
    }
    int delay = 0;
    if (mode == M_DELAY) {
        if (target_all)
            delay = (i < 0 || k > 1);
        else
            delay = (i >= 0 && !strcmp(name, target_name) && k == target_k);
    }
    enum mode m = mode;
    pthread_mutex_unlock(&lock);

    if (hit && m == M_HOLD) {
        write_marker("hold", name, k, g);
        for (;;) pause();
    }
    if (hit && m == M_EIO) {
        write_marker("eio", name, k, g);
        errno = EIO;
        return -1;
    }
    if (delay) {
        struct timespec ts = {delay_ms / 1000, (delay_ms % 1000) * 1000000L};
        while (nanosleep(&ts, &ts) != 0 && errno == EINTR) {
        }
    }
    return real_fdatasync(fd);
}
