import subprocess,os,re,sys
SP='/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad'
W=SP+'/pr65m'; C=W+'/crates/open-wal-replica/'
env=dict(os.environ,CARGO_TARGET_DIR=SP+'/pr63-target',PROPTEST_CASES='24')
S='src/shipper.rs'; R='src/receiver.rs'; T='tests/common/mod.rs'
M={
 'acked_plus_1':[(S,"r.acked.fetch_max(durable_lsn.0, Ordering::AcqRel);","r.acked.fetch_max(durable_lsn.0 + 1, Ordering::AcqRel);")],
 'margin_ignored':[(S,"acked.saturating_sub(policy.margin) // rows 5, 7","{ let _ = policy.margin; acked } // rows 5, 7")],
 'hold_s_plus_1':[(S,"                s.0 // row 1","                s.0 + 1 // row 1")],
 'needs_reseed_never_set':[(S,"Answer::Reseed { .. } => self.needs_reseed[id] = true,","Answer::Reseed { .. } => {}")],
 'run_ignores_reseed':[(R,"                    | ReplError::ReseedRequired { .. }\n","")],
 'hold_never_released':[(S,"if self.holds[id] == Some(d) {","if false && self.holds[id] == Some(d) {")],
 'cap_at_durable':[(S,"            up_to: snapshot_lsn,","            up_to: { let _ = snapshot_lsn; Lsn(durable) },")],
}
for n,eds in M.items():
    if sys.argv[1:] and n not in sys.argv[1:]: continue
    orig={}
    try:
        for f,a,b in eds:
            p=C+f; o=open(p).read(); orig.setdefault(p,o); assert o.count(a)==1,(n,o.count(a))
            open(p,'w').write(o.replace(a,b))
        r=subprocess.run(['cargo','test','-p','open-wal-replica','--test','model_oracle'],cwd=W,env=env,capture_output=True,text=True,timeout=1500)
        out=r.stdout+r.stderr
        failed=sorted(set(re.findall(r'^test (\S+) \.\.\. FAILED',out,re.M)))
        msgs=sorted(set(m[:150] for m in re.findall(r'replica model breach at [^:]*: ([^\n]*)',out)))
        err=re.search(r'error(\[|:)[^\n]*',out)
        print('###',n,'rc',r.returncode,'failed',[f[:4] for f in failed],'|',msgs[:3], err.group(0) if err else '',flush=True)
    except Exception as e:
        print('###',n,'EXC',repr(e)[:200],flush=True)
    finally:
        for p,o in orig.items(): open(p,'w').write(o)
