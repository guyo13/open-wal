import sys, os, shutil
R="/tmp/claude-0/-home-user-open-wal/712b65fa-d710-52aa-839d-3d6d7041988e/scratchpad/rev66"
M=R+"/_mut"
LIB="crates/open-wal-replica/src/"
H="crates/open-wal-replica-harness/src/"
MUT={
"M1":[(LIB+"shipper.rs","        self.w.producer.capture(lsn, payload);\n","        self.w.producer.capture(lsn, payload);\n        self.w.producer.release(lsn);\n")],
"M3":[(LIB+"receiver.rs","                    let durable_lsn = self.wal.durable_lsn();\n                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;","                    let durable_lsn = self.wal.last_lsn();\n                    self.send(stream, &Frame::Heartbeat { durable_lsn })?;")],
"M4":[(LIB+"receiver.rs","                    if lsn != expected {\n                        return Err(ReplError::Contiguity { expected, got: lsn });\n                    }\n","                    let _ = expected;\n"),
      (LIB+"receiver.rs","                    if got != lsn {\n                        return Err(ReplError::Contiguity { expected: lsn, got });\n                    }\n","")],
"M6":[(LIB+"shipper.rs","            self.next = send_check(self.next, lsn)?;\n            wire::encode_record(&mut self.out, lsn, payload);\n","            self.next = send_check(self.next, lsn)?;\n            wire::encode_record(&mut self.out, lsn, payload);\n            if lsn.0 % 97 == 0 { wire::encode_record(&mut self.out, lsn, payload); }\n")],
"M10":[(LIB+"shipper.rs","                acked.saturating_sub(policy.margin) // rows 5, 7","                { let _ = acked; u64::MAX } // rows 5, 7")],
"M11":[(LIB+"shipper.rs","            } else if !policy.pinned.contains(&id)\n                && policy","            } else if policy")],
"M12":[(LIB+"shipper.rs","        r.acked.fetch_max(durable_lsn.0, Ordering::AcqRel);","        r.acked.fetch_max(durable_lsn.0 + 1, Ordering::AcqRel);")],
"M16":[(LIB+"receiver.rs","        let _ = self.send(stream, &Frame::Ack { durable_lsn: w });","        let _ = self.send(stream, &Frame::Ack { durable_lsn: Lsn(w.0 + 1) });")],
"M26":[(LIB+"receiver.rs","                None => self.cfg.idle_timeout,","                None => None,")],
"M27":[(LIB+"shipper.rs","    (cfg.heartbeat * 3).max(cfg.io_timeout)\n","    (cfg.heartbeat * 3).max(cfg.io_timeout) * 1000\n")],
"M9":[(LIB+"shipper.rs","        if cursor < oldest {\n            return Answer::Reseed { oldest };","        if false {\n            return Answer::Reseed { oldest };")],
"M5":[(LIB+"wire.rs","            if u32_at(body, 8) != record_crc(lsn, payload) {","            if false && u32_at(body, 8) != record_crc(lsn, payload) {")],
"V1":[(H+"driver.rs","        n.signal(libc::SIGSTOP);","        let _ = libc::SIGSTOP;")],
}
def restore():
    for d in (LIB,H):
        for f in os.listdir(R+"/"+d):
            p=R+"/"+d+f
            if os.path.isfile(p):
                shutil.copyfile(p, M+"/"+d+f)
restore()
name=sys.argv[1]
if name!="none":
    for f,a,b in MUT[name]:
        s=open(M+"/"+f).read()
        assert s.count(a)==1,(name,f,s.count(a))
        open(M+"/"+f,"w").write(s.replace(a,b))
print("applied",name)
