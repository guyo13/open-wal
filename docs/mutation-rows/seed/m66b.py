import subprocess,os,re,sys
SP='/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad'
W=SP+'/pr66m'; LIB=W+'/crates/open-wal-replica/src/'; H=W+'/crates/open-wal-replica-harness/src/'
env0=dict(os.environ,CARGO_TARGET_DIR=SP+'/pr63-target')
M={
 'V1_sigstop_noop':([(H+'driver.rs',"n.signal(libc::SIGSTOP);","let _ = libc::SIGSTOP;")],'bounce',{'RM7A_CELL':'pause'}),
 'M26_rx_idle_timeout_off':([(LIB+'receiver.rs',"                None => self.cfg.idle_timeout,","                None => None,")],'link',{}),
 'M27_ack_timeout_x1000':([(LIB+'shipper.rs',"    (cfg.heartbeat * 3).max(cfg.io_timeout)\n","    (cfg.heartbeat * 3).max(cfg.io_timeout) * 1000\n")],'link',{}),
 'M3_hb_last_lsn':([(LIB+'receiver.rs',"                    let durable_lsn = self.wal.durable_lsn();\n                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;","                    let durable_lsn = self.wal.last_lsn();\n                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;")],'link',{}),
 'M4_rx_no_contiguity':([(LIB+'receiver.rs',"                    if lsn != expected {\n                        return Err(ReplError::Contiguity { expected, got: lsn });\n                    }\n","                    let _ = expected;\n"),(LIB+'receiver.rs',"                    if got != lsn {\n                        return Err(ReplError::Contiguity { expected: lsn, got });\n                    }\n","                    let _ = got;\n")],'link',{}),
 'M10_bound_ignores_acked':([(LIB+'shipper.rs',"                acked.saturating_sub(policy.margin) // rows 5, 7","                { let _ = acked; u64::MAX } // rows 5, 7")],'bounce',{'RM7A_CELL':'catchup'}),
 'M1_release_on_capture':([(LIB+'shipper.rs',"        self.w.producer.capture(lsn, payload);\n","        self.w.producer.capture(lsn, payload);\n        self.w.producer.release(lsn);\n")],'n1',{}),
 'M11_pinned_ignored':([(LIB+'shipper.rs',"            } else if !policy.pinned.contains(&id)\n                && policy","            } else if policy")],'archive',{}),
}
for n,(eds,test,ev) in M.items():
    if sys.argv[1:] and n not in sys.argv[1:]: continue
    orig={}
    try:
        for p,a,b in eds:
            o=open(p).read(); orig.setdefault(p,o); cur=open(p).read()
            assert cur.count(a)==1,(n,a[:40],cur.count(a))
            open(p,'w').write(cur.replace(a,b))
        r=subprocess.run(['cargo','test','-p','open-wal-replica-harness','--test',test,'--','--nocapture','--test-threads=1'],cwd=W,env=dict(env0,**ev),capture_output=True,text=True,timeout=1500)
        out=r.stdout+r.stderr
        failed=sorted(set(re.findall(r'^test (\S+) \.\.\. FAILED',out,re.M)))
        verd={v:len(re.findall(v,out)) for v in ('INCONCLUSIVE','FAIL','PASS')}
        msgs=sorted(set(m[:170] for m in re.findall(r'(?:rule \d[^\n]*|replica [a-z0-9]+: [^\n]*|archive [a-z0-9]+: [^\n]*|not observed[^\n]*)',out)))[:4]
        err=re.search(r'error(\[|:)[^\n]*',out)
        print('###',n,test,'rc',r.returncode,'failed',failed,verd,'|',msgs, err.group(0)[:120] if err else '',flush=True)
        open(SP+'/m66b-'+n+'.out','w').write(out)
    except Exception as e:
        print('###',n,'EXC',repr(e)[:300],flush=True)
    finally:
        for p,o in orig.items(): open(p,'w').write(o)
