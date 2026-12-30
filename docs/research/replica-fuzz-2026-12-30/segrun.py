import sys, subprocess, resource, time, json, os
t, core, ev, need = sys.argv[1], sys.argv[2], sys.argv[3], float(sys.argv[4])
os.sched_setaffinity(0, {int(core)})
cpu = 0.0; seg = 0; execs = 0
state = f"{ev}/seg_{t}.jsonl"
while cpu < need:
    seg += 1
    log = f"{ev}/run_{t}.{seg:03d}.log"
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    t0 = time.time()
    with open(log, "wb") as f:
        rc = subprocess.call(["cargo", "+nightly", "fuzz", "run", t, "--target", "x86_64-unknown-linux-gnu",
            f"fuzz/corpus/{t}", f"fuzz/seeds/{t}", "--", "-max_total_time=1800", "-rss_limit_mb=1400",
            "-timeout=300", "-print_final_stats=1"], stdout=f, stderr=subprocess.STDOUT)
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    c = (after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime)
    cpu += c
    e = 0
    for line in open(log, errors="replace"):
        if line.startswith("stat::number_of_executed_units:"): e = int(line.split()[-1])
    execs += e
    with open(state, "a") as s:
        s.write(json.dumps({"seg": seg, "rc": rc, "cpu_s": c, "wall_s": time.time() - t0, "execs": e, "cpu_total": cpu, "execs_total": execs}) + "\n")
    if rc != 0:
        break
open(f"{ev}/done_{t}", "w").write(str(rc))
