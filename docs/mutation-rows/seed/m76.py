# PR #76 (kickoff P, WAL §8.1 step 1a: every recovering `open` drops the segment
# files' cached pages before it reads them; audit F1) — the INDEPENDENT
# REVIEWER's rows. Written against the PR head f5e1453 merged with main c75923e.
# Run from the repository root:
#   python3 docs/mutation-rows/seed/m76.py <row>     then run the gates, then
#   git checkout src/
# Gates used:
#   T   = cargo test (root)
#   P3  = scripts/m8/cache-drop-presence.sh            (strace, rules 1-9)
#   K2  = scripts/m8/open-sync-presence.sh
#   P1  = scripts/m8/f1-reopen.sh run                  (root; loop on tmpfs)
# Row -> observed (2026-12-25, kernel 6.18.44, ext4; each row applied, the
# patch hash checked before and after the gates, then reverted). T passed 231
# for every row: no unit or integration test sees any of them.
#   a_other_fd            P3 rule 1 only ("expected exactly 1 fadvise64 on the
#                         descriptor that open reads ... through, got 0").
#                         P1 all PASS: the advice acts on the inode, not the
#                         descriptor, so it is behaviourally equivalent.
#   b_active_only         P3 rule 1; P1c: the default build prints VIOLATION(F1)
#                         (d1=67 w=68 d2=BadSegmentHeader).
#   c_after_verify_read   P3 rule 1 only ("comes after the first pread64").
#                         P1 all PASS: the §8.4 site dropped the highest file's
#                         pages a moment earlier.
#   c2_after_verify_only  as c with the §8.4 call removed too: P3 rule 1;
#                         P1a VIOLATION(F1), P1b FAIL.
#   d_len_minus_4096      P3 PASSES (its segments are 4096 bytes, so
#                         size - 4096 == 0 == "to the end of the file" and
#                         rule 2 sees 0, 0). Caught by P1c only (root, loop on
#                         tmpfs): the default build prints VIOLATION(F1).
#   e_fsyncfailed         P3 rule 8 ("open must fail with WalError::Io").
#   f_einval_tolerated    P3 rule 8 ("the workload exited 0 ... not tolerated").
#   g_only_full_size      P3 rule 1, discard case only (the size-0 highest file
#                         gets no call). P1 all PASS.
#   h_in_recover_segment  P3 rule 1 ("comes after the first pread64"); P1c FAIL
#                         (d1=ContiguityViolation: header from the cache, records
#                         from the device).
#   i_reopen_after_drop   P3 rule 1 only. P1 all PASS.
# K2 passed for every row.
import sys
S='src/segment.rs'; W='src/wal.rs'; R='src/recovery.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:60]); open(p,'w').write(s.replace(a,b))

# The call in `recover_all` (12 spaces) and the one at the §8.4 site (8 spaces).
RA="""            // precedes this: step 5 issues the only one.
            segment::drop_cached_pages(&file)?;
"""
D84="""        // header that the device does not have.
        segment::drop_cached_pages(&file)?;
"""
CALL="rustix::fs::fadvise(file, 0, None, rustix::fs::Advice::DontNeed)"
CLEAN_ZERO="""        }
        segment::zero_to_eof(file, x, ctx.segment_size)?;
    }
    Ok(SegmentRecovery {"""

def a_other_fd():
    # The drop is issued on a second, read-only descriptor that is closed at once,
    # not on the descriptor recovery reads through (both sites).
    sub(W,RA,"""            // precedes this: step 5 issues the only one.
            {
                let other = File::open(dir.join(segment::filename_for(base)))?;
                segment::drop_cached_pages(&other)?;
            }
""")
    sub(W,D84,"""        // header that the device does not have.
        {
            let other = File::open(&path)?;
            segment::drop_cached_pages(&other)?;
        }
""")

def b_active_only():
    sub(W,RA,"""            // precedes this: step 5 issues the only one.
            if is_active {
                segment::drop_cached_pages(&file)?;
            }
""")

def _after_verify():
    # recover_all no longer advises the active segment; recovery does, after the
    # F2 verify read (`first_nonzero`) and before the zeroing.
    sub(W,RA,"""            // precedes this: step 5 issues the only one.
            if !is_active {
                segment::drop_cached_pages(&file)?;
            }
""")
    sub(R,CLEAN_ZERO,"""        }
        segment::drop_cached_pages(file)?;
        segment::zero_to_eof(file, x, ctx.segment_size)?;
    }
    Ok(SegmentRecovery {""")

def c_after_verify_read():
    _after_verify()

def c2_after_verify_only():
    _after_verify()
    sub(W,D84,"        // header that the device does not have.\n")

def d_len_minus_4096():
    sub(S,"    match "+CALL+" {","""    let len = file.metadata()?.len().saturating_sub(4096);
    match rustix::fs::fadvise(file, 0, core::num::NonZeroU64::new(len), rustix::fs::Advice::DontNeed) {""")

def e_fsyncfailed():
    sub(W,RA,"""            // precedes this: step 5 issues the only one.
            segment::drop_cached_pages(&file).map_err(WalError::FsyncFailed)?;
""")
    sub(W,D84,"""        // header that the device does not have.
        segment::drop_cached_pages(&file).map_err(WalError::FsyncFailed)?;
""")

def f_einval_tolerated():
    sub(S,"Err(rustix::io::Errno::NOSYS | rustix::io::Errno::OPNOTSUPP) => Ok(()),\n        Err(e) => {\n            let os",
          "Err(rustix::io::Errno::NOSYS | rustix::io::Errno::OPNOTSUPP | rustix::io::Errno::INVAL) => Ok(()),\n        Err(e) => {\n            let os")

def g_only_full_size():
    sub(W,RA,"""            // precedes this: step 5 issues the only one.
            if file.metadata()?.len() == config.segment_size {
                segment::drop_cached_pages(&file)?;
            }
""")
    sub(W,D84,"""        // header that the device does not have.
        if file.metadata()?.len() == config.segment_size {
            segment::drop_cached_pages(&file)?;
        }
""")

def h_in_recover_segment():
    # Forbidden placement: the `recover_all` call moves into
    # `recovery::recover_segment` (after the header read and the continuity check).
    sub(W,RA,"            // precedes this: step 5 issues the only one.\n")
    sub(R,"""    let mut buf = Vec::new();
    let mut offset = HEADER_SIZE;
    // `None` once""","""    segment::drop_cached_pages(file)?;
    let mut buf = Vec::new();
    let mut offset = HEADER_SIZE;
    // `None` once""")

def i_reopen_after_drop():
    # §8.4 site: drop, close, reopen, read through the new descriptor (no drop).
    sub(W,D84,"""        // header that the device does not have.
        segment::drop_cached_pages(&file)?;
        drop(file);
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
""")

ROWS={k:v for k,v in list(globals().items()) if callable(v) and k[0] in 'abcdefghi' and k[1] in '_2'}
if __name__=='__main__':
    if len(sys.argv)!=2 or sys.argv[1] not in ROWS:
        sys.exit('usage: m76.py <row>; rows: '+' '.join(sorted(ROWS)))
    ROWS[sys.argv[1]]()
