import sys
R='crates/open-wal-replica/src/receiver.rs'; S='crates/open-wal-replica/src/shipper.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:50]); open(p,'w').write(s.replace(a,b))
SEED="""        let seed = s
            .checked_next()
            .ok_or(ReplError::LsnExhausted { last: s })?;"""
OPEN2="""        create_dir_durably(dir, parent)?;
        let (wal, _report) = Wal::options()
            .seed(seed)"""
M={
 'seed_s': lambda: sub(R,SEED,"        let seed = s; let _ = ReplError::LsnExhausted { last: s };"),
 'seed_s2': lambda: sub(R,SEED,SEED+"\n        let seed = seed.checked_next().unwrap();"),
 'keep_stale': lambda: sub(R,"        if wal.durable_lsn() >= s {","        if true || wal.durable_lsn() >= s {"),
 'le_boundary': lambda: sub(R,"        if wal.durable_lsn() >= s {","        if wal.durable_lsn() > s {"),
 'delete_not_rename': lambda: sub(R,"    std::fs::rename(dir, &stale)?;","    std::fs::remove_dir_all(dir)?;"),
 'first_open_seedless': lambda: sub(R,"""        let (wal, _report) = Wal::options()
            .seed(seed)
            .observer(observer())
            .open(dir, cfg.wal_config)?;
        if wal.durable_lsn() >= s {""","""        let (wal, _report) = Wal::options()
            .observer(observer())
            .open(dir, cfg.wal_config)?;
        if wal.durable_lsn() >= s {"""),
 'reopen_seedless': lambda: sub(R,OPEN2,"""        create_dir_durably(dir, parent)?;
        let (wal, _report) = Wal::options()"""),
 'always_stale0': lambda: sub(R,"        if !exists(&candidate)? {","        if true {"),
 'no_fsync_after_rename': lambda: sub(R,"    std::fs::rename(dir, &stale)?;\n    fsync_dir(parent)?;","    std::fs::rename(dir, &stale)?;"),
 'no_fsync_after_mkdir': lambda: sub(R,"    std::fs::create_dir(dir)?;\n    fsync_dir(parent)","    std::fs::create_dir(dir)?;\n    let _ = parent; Ok(())"),
 'no_durable_check': lambda: sub(S,"        if s > durable {\n            return Err(invalid);\n        }","        let _ = durable;"),
 'no_oldest_check': lambda: sub(S,"            Some(seed) if seed >= oldest => {}","            Some(_) => {}"),
 'clear_any_join': lambda: sub(S,"                if self.holds[id].is_some_and(|s| d >= s) {","                if self.holds[id].is_some() {"),
 'never_clear': lambda: sub(S,"                if self.holds[id].is_some_and(|s| d >= s) {","                if false {"),
 'no_writer_acked': lambda: sub(S,"                acked.store(d.0, Ordering::Release);\n                self.needs_reseed[id] = false;","                let _ = acked;\n                self.needs_reseed[id] = false;"),
 'needs_never_cleared': lambda: sub(S,"                self.needs_reseed[id] = false;\n",""),
 'needs_not_excluded': lambda: sub(S,"                None if self.reseed.needs_reseed[id] => None,\n",""),
}
M[sys.argv[1]]()
