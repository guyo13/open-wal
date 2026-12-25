import subprocess,os,re,sys
SP='/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad'
W=SP+'/pr65m'; C=W+'/crates/open-wal-replica/'
env=dict(os.environ,CARGO_TARGET_DIR=SP+'/pr63-target')
S='src/shipper.rs'; R='src/receiver.rs'
M={
 '1a_release_on_capture':(S,"        self.w.producer.capture(lsn, payload);\n    }","        self.w.producer.capture(lsn, payload);\n        self.w.producer.release(lsn);\n    }",'d13'),
 '4_never_reseed':(S,"        if cursor < oldest {\n            return Answer::Reseed { oldest };","        if false && cursor < oldest {\n            return Answer::Reseed { oldest };",'d03'),
 '5_reseed_at_boundary':(S,"        if cursor < oldest {\n            return Answer::Reseed { oldest };","        if cursor <= oldest && oldest.0 > 1 {\n            return Answer::Reseed { oldest };",'d05'),
 '8_keep_log':(R,"if wal.durable_lsn() >= s {","if true || wal.durable_lsn() >= s {",'d03'),
 '9_ignore_hold':(S,"let term = if let Some(s) = self.reseed.holds[id] {","let term = if let Some(s) = self.reseed.holds[id].filter(|_| false) {",'d10'),
 '10_ignore_acked':(S,"acked.saturating_sub(policy.margin) // rows 5, 7","{ let _ = acked; snapshot_lsn.0 } // rows 5, 7",'d11'),
}
for n,(f,a,b,t) in M.items():
    if sys.argv[1:] and n not in sys.argv[1:]: continue
    p=C+f; o=open(p).read(); assert o.count(a)==1,(n,o.count(a))
    open(p,'w').write(o.replace(a,b))
    try:
        r=subprocess.run(['cargo','test','-p','open-wal-replica','--test','model_oracle','--',t+'_'],cwd=W,env=env,capture_output=True,text=True,timeout=900)
        out=r.stdout+r.stderr
        m=re.search(r'replica model breach[^\n]*',out) or re.search(r'error(\[|:)[^\n]*',out)
        print('###',n,t,'rc',r.returncode,'|',(m.group(0)[:260] if m else out[-300:]),flush=True)
    finally:
        open(p,'w').write(o)
