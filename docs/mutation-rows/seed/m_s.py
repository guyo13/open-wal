# Kickoff S (replica RM8b, the soak) — the implementing agent's falsifiability rows.
# Written against the kickoff-S PR head. Run from the repository root:
#   python3 docs/mutation-rows/seed/m_s.py <row>
#   REPL_SOAK_SECONDS=600 scripts/replica/soak.sh        (must FAIL, with the message below)
#   git checkout crates/
# Each row must fail a run of at most 10 minutes on the default seed.
# Row -> what must fail:
#   fd_leak             the fd gate ("monitor breach: fd gate: …")
#   replica_no_checkpoint  the disk gate ("monitor breach: disk gate: …")
#   pin_ignored         the archive-lag round ("the pinned archive … was answered RESEED_REQUIRED"),
#                       then the validator's rules 4 and 6 and the final archive check on the stopped
#                       directories
#   release_on_capture  a round boundary's validation (rule 2, R1) or the primary's ERR (rule 6)
#   ack_before_commit   no source edit: the feature build. A round boundary's validation, rule 3:
#     REPL_SOAK_SECONDS=600 REPL_SOAK_FEATURES=inject_ack_before_commit scripts/replica/soak.sh
import sys
R='crates/open-wal-replica/src/receiver.rs'
S='crates/open-wal-replica/src/shipper.rs'
B='crates/open-wal-replica-harness/src/bin/repl_replica.rs'
def sub(p,a,b,n=1):
    s=open(p).read(); assert s.count(a)==n,(p,s.count(a),a[:60]); open(p,'w').write(s.replace(a,b))
ROWS={
 # One descriptor leaked per session, in the receiver.
 'fd_leak': lambda: sub(R,"        let _ = stream.set_nodelay(true);\n        let res = self.session(&stream);",
    "        let _ = stream.set_nodelay(true);\n        std::mem::forget(stream.try_clone());\n        let res = self.session(&stream);"),
 # A replica that reports its checkpoints and never makes them.
 'replica_no_checkpoint': lambda: sub(B,"        if let Err(e) = rx.wal_mut().checkpoint(Lsn(up_to)) {",
    "        if let Err(e) = rx.wal_mut().checkpoint(Lsn(0)) {"),
 # checkpoint_bound gives a pinned replica up for lag like any other.
 'pin_ignored': lambda: sub(S,"            } else if !policy.pinned.contains(&id)\n                && policy",
    "            } else if policy"),
 # Release on capture, in the shipper.
 'release_on_capture': lambda: sub(S,"        self.w.producer.capture(lsn, payload);\n    }",
    "        self.w.producer.capture(lsn, payload);\n        self.w.producer.release(lsn);\n    }"),
}
if __name__=='__main__':
    ROWS[sys.argv[1]]()
