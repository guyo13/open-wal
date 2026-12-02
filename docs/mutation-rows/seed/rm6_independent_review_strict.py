import sys, subprocess, shutil, os, re, time
ROOT='/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad'
CR=ROOT+'/rev65/crates/open-wal-replica'
L=ROOT+'/rev65-logs'
env=dict(os.environ, CARGO_TARGET_DIR=ROOT+'/rev65-target')
S='src/shipper.rs'; R='src/receiver.rs'; W='src/wire.rs'; G='src/ring.rs'
M={
'B_release_w_minus_1':[(S,"self.w.producer.release(w);","self.w.producer.release(Lsn(w.0.saturating_sub(1)));")],
'C_rx_ack_w_minus_1':[(R,"let _ = self.send(stream, &Frame::Ack { durable_lsn: w });","let _ = self.send(stream, &Frame::Ack { durable_lsn: Lsn(w.0 - 1) });")],
'D_rx_never_acks':[(R,"let _ = self.send(stream, &Frame::Ack { durable_lsn: w });","let _ = stream;")],
'E_needs_reseed_never_cleared':[(S,"                self.needs_reseed[id] = false;\n","")],
'F_hold_released_on_any_serve':[(S,"if self.holds[id] == Some(d) {","if self.holds[id].is_some() {")],
'G_acked_never_set_from_hello':[(S,"                acked.store(d.0, Ordering::Release);\n","                let _ = acked;\n"),(S,"            r.acked.store(d.0, Ordering::Release);\n            set_status(r, ReplicaStatus::NeedsReseed);","            set_status(r, ReplicaStatus::NeedsReseed);"),(S,"    r.acked.store(d.0, Ordering::Release);\n    send(\n","    send(\n")],
'H_chunk_drops_last_record':[(S,"        Ok((last, reader.position()))","        if records > 1 { let cut = buf.len() - CHUNK_HEADER - 0; let _ = cut; let mut off = 0usize; let mut prev = 0usize; while off < buf.len() { prev = off; let len = u32::from_le_bytes(buf[off+8..off+12].try_into().unwrap()) as usize; off += CHUNK_HEADER + len; } buf.truncate(prev); }\n        Ok((last, reader.position()))")],
'I_heartbeat_wrong_watermark':[(S,"                durable_lsn: released,\n","                durable_lsn: Lsn(released.0 + 5),\n"),(S,"                            durable_lsn: c.released(),","                            durable_lsn: Lsn(c.released().0 + 5),")],
'J_open_seeded_cold_starts_at_s':[(R,"        let seed = s\n            .checked_next()\n            .ok_or(ReplError::LsnExhausted { last: s })?;","        let seed = s;")],
'K_set_aside_deletes':[(R,"    std::fs::rename(dir, &stale)?;","    std::fs::remove_dir_all(dir)?;")],
'L_serving_oldest_stale':[(S,"        Answer::Serve { oldest, how }\n    }","        Answer::Serve { oldest: Lsn(1), how }\n    }")],
'M_rx_no_commit_at_session_end':[(R,"        let res = match (res, self.commit_and_ack(&stream)) {\n            (_, Err(poison)) => Err(poison),\n            (r, Ok(())) => r,\n        };","")],
'N_primary_acked_plus_1':[(S,"        r.acked.fetch_max(durable_lsn.0, Ordering::AcqRel);","        r.acked.fetch_max(durable_lsn.0 + 1, Ordering::AcqRel);")],
'O_hold_term_s_plus_1':[(S,"                s.0 // row 1","                s.0 + 1 // row 1")],
'P_decode_skips_crc':[(W,"if u32_at(body, 8) != record_crc(lsn, payload) {","if false && u32_at(body, 8) != record_crc(lsn, payload) {")],
'Q_needs_reseed_never_set':[(S,"Answer::Reseed { .. } => self.needs_reseed[id] = true,","Answer::Reseed { .. } => {}")],
'R_stream_drops_a_record':[(S,"                Ok(n) => {\n                    wire::encode_record(out, lsn, p);","                Ok(n) => {\n                    if lsn.0 % 7 != 3 { wire::encode_record(out, lsn, p); }")],
'T_rx_ignores_duplicate':[(R,"                    if lsn != expected {\n                        return Err(ReplError::Contiguity { expected, got: lsn });\n                    }\n                    let got = self.append(payload)?;","                    if lsn < expected { continue; }\n                    if lsn != expected {\n                        return Err(ReplError::Contiguity { expected, got: lsn });\n                    }\n                    let got = self.append(payload)?;")],
'U_rx_heartbeat_reports_last_lsn':[(R,"                    let durable_lsn = self.wal.durable_lsn();\n                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;","                    let durable_lsn = self.wal.last_lsn();\n                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;")],
'Z_hold_never_released':[(S,"if self.holds[id] == Some(d) {","if false && self.holds[id] == Some(d) {")],
'V_margin_ignored':[(S,"acked.saturating_sub(policy.margin) // rows 5, 7","{ let _ = policy.margin; acked } // rows 5, 7")],
'X_join_reseed_uses_durable_minus':[(S,"        if cursor < oldest {\n            return Answer::Reseed { oldest };","        if d < oldest {\n            return Answer::Reseed { oldest };")],
'Y_rx_hello_minus_1':[(R,"                durable_lsn: self.wal.durable_lsn(),\n            },\n        )?;","                durable_lsn: Lsn(self.wal.durable_lsn().0.saturating_sub(1)),\n            },\n        )?;")],
'AA_catchup_ceiling_released_minus':[(S,"        if cursor > released {\n            return Answer::Wait;","        if cursor >= released {\n            return Answer::Wait;")],
'AB_chunk_pos_reused_wrong':[(S,"if let Some(p) = pos.filter(|p| p.next_lsn() == cursor) {","if let Some(p) = pos {")],
'AC_unprotected_lists_healthy':[(S,"            } else if !self.seen[id] {\n                bound.unseen.push(id); // row 4\n                0","            } else if !self.seen[id] {\n                bound.unprotected.push(id); // row 4\n                continue;")],
}

M['AO_rx_reseed_required_not_fatal']=[(R,"                    e @ (ReplError::Wal(_)\n                    | ReplError::ReseedRequired { .. }\n                    | ReplError::LsnExhausted { .. }),","                    e @ (ReplError::Wal(_)\n                    | ReplError::LsnExhausted { .. }),")]
M['AS_unseen_does_not_pin']=[(S,"                bound.unseen.push(id); // row 4\n                0","                bound.unseen.push(id); // row 4\n                continue;")]
M['BI_bound_caps_at_durable_not_snapshot']=[(S,"            up_to: snapshot_lsn,\n            unprotected: Vec::new(),","            up_to: Lsn(durable.max(snapshot_lsn.0)),\n            unprotected: Vec::new(),")]
def restore():
    for d in ('src',):
        shutil.rmtree(CR+'/'+d); shutil.copytree(L+'/src.orig', CR+'/'+d, copy_function=shutil.copyfile)
def run(name):
    restore()
    for f,old,new in M[name]:
        p=CR+'/'+f; t=open(p).read()
        assert t.count(old)==1, (name,f,old,t.count(old))
        open(p,'w').write(t.replace(old,new))
    b=subprocess.run(['cargo','test','-p','open-wal-replica','--test','model_oracle','--no-run','--message-format=json'],cwd=ROOT+'/rev65',env=env,capture_output=True,text=True)
    if b.returncode!=0:
        restore(); print(name,'BUILD FAIL'); print(b.stderr[-1500:]); return
    exe=None
    for line in b.stdout.splitlines():
        m=re.search(r'"executable":"([^"]*model_oracle[^"]*)"',line)
        if m: exe=m.group(1)
    out={}
    t0=time.time()
    r1=subprocess.run([exe],env=dict(os.environ,PROPTEST_MAX_SHRINK_ITERS='3',REVIEW_STRICT='1'),capture_output=True,text=True,timeout=900)
    r2=subprocess.run([exe,'model_random_scripts'],env=dict(os.environ,PROPTEST_CASES='300',PROPTEST_MAX_SHRINK_ITERS='3',REVIEW_STRICT='1'),capture_output=True,text=True,timeout=1800)
    restore()
    open(L+'/strict-'+name+'.log','w').write(r1.stdout+r1.stderr+'\n=====P300=====\n'+r2.stdout+r2.stderr)
    failed=sorted(set(re.findall(r'^test (\S+) \.\.\. FAILED',r1.stdout,re.M)))
    print('###',name,'full rc=%d'%r1.returncode,'failed=',failed,'| p300 rc=%d'%r2.returncode,'| %.0fs'%(time.time()-t0),flush=True)
for n in sys.argv[1:]:
    try: run(n)
    except Exception as e:
        restore(); print('###',n,'EXC',repr(e)[:300],flush=True)
