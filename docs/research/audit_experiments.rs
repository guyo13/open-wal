//! Audit experiments (scratch only).
use open_wal::{Lsn, Wal, WalConfig, WalError};
use std::os::unix::fs::FileExt;

const SEG: u64 = 64 * 1024;
fn cfg() -> WalConfig { WalConfig { segment_size: SEG, max_record_size: 8192 } }
fn framed(len: usize) -> u64 { ((20 + len as u64) + 7) & !7 }
fn seg(dir: &std::path::Path) -> std::fs::File {
    std::fs::OpenOptions::new().read(true).write(true).open(dir.join("00000000000000000001.wal")).unwrap()
}
fn replay(wal: &Wal) -> Vec<(u64, Vec<u8>)> {
    let mut r = wal.reader_from(Lsn(0)).unwrap();
    let mut v = vec![];
    while let Some(x) = r.next() { let (l, p) = x.unwrap(); v.push((l.0, p.to_vec())); }
    v
}

/// E1: non-prefix persistence of ONE unacked multi-block commit:
/// first 4 KiB block of the batch lost (reads as preallocated zeros), later blocks persisted.
#[test]
fn e1_zero_hole_then_stale_records_resurrect() {
    let d = tempfile::tempdir().unwrap();
    let p = [0xAAu8; 1000];
    let x;
    {
        let (mut w, _) = Wal::open(d.path(), cfg()).unwrap();
        for _ in 0..3 { w.append(&p).unwrap(); }
        assert_eq!(w.commit().unwrap(), Lsn(3));           // acked 1..=3
        x = 64 + 3 * framed(1000);
        for i in 0..10u8 { w.append(&[i; 1000]).unwrap(); } // batch 4..=13, "OLD timeline"
        w.commit().unwrap(); // stands in for pwrite done, fdatasync not returned
    }
    // Power loss: the blocks holding the first record(s) of the batch did not persist.
    // Zero [x, x+framed) = record 4 only (its blocks lost); records 5..13 persisted.
    let f = seg(d.path());
    f.write_all_at(&vec![0u8; framed(1000) as usize], x).unwrap();
    drop(f);

    let (mut w, rep) = Wal::open(d.path(), cfg()).unwrap();
    eprintln!("E1 after power loss: durable={:?} tail={:?}", rep.durable_lsn, rep.tail_state);
    assert_eq!(rep.durable_lsn, Lsn(3));
    // remainder of the segment is NOT zero although the tail was reported Clean
    let mut tail = vec![0u8; (SEG - x) as usize];
    seg(d.path()).read_exact_at(&mut tail, x).unwrap();
    eprintln!("E1 nonzero bytes past write_offset after open: {}", tail.iter().filter(|&&b| b != 0).count());
    // NEW timeline: the application commits ONE different record of the same size.
    w.append(&[0xEEu8; 1000]).unwrap();
    assert_eq!(w.commit().unwrap(), Lsn(4));
    eprintln!("E1 live durable after commit: {:?}; live replay len {}", w.durable_lsn(), replay(&w).len());
    drop(w);
    // Clean restart, no further crash.
    let (w, rep) = Wal::open(d.path(), cfg()).unwrap();
    let recs = replay(&w);
    eprintln!("E1 reopen: durable={:?} tail={:?} replayed={} last payload byte={:?}",
        rep.durable_lsn, rep.tail_state, recs.len(), recs.last().map(|r| r.1[0]));
}

/// E2: non-prefix persistence where a middle block is lost: record straddling
/// the lost block is torn, a later record of the SAME unacked batch is intact.
#[test]
fn e2_unacked_batch_middle_block_lost_is_fatal() {
    let d = tempfile::tempdir().unwrap();
    let x;
    {
        let (mut w, _) = Wal::open(d.path(), cfg()).unwrap();
        w.append(&[1u8; 100]).unwrap();
        assert_eq!(w.commit().unwrap(), Lsn(1));
        x = 64 + framed(100);
        for i in 0..10u8 { w.append(&[i + 2; 1000]).unwrap(); } // unacked batch 2..=11
        w.commit().unwrap(); // stands in for pwrite done, fdatasync not returned
    }
    // Power loss: the 4 KiB block [4096, 8192) did not persist (zeros); others did.
    let f = seg(d.path());
    f.write_all_at(&[0u8; 4096], 4096).unwrap();
    drop(f);
    let _ = x;
    match Wal::open(d.path(), cfg()) {
        Ok((_, rep)) => eprintln!("E2: open Ok durable={:?} tail={:?}", rep.durable_lsn, rep.tail_state),
        Err(e) => eprintln!("E2: open Err {:?}", e),
    }
}

/// E3: process crash in the middle of zero_to_eof (prefix of zeroing applied).
#[test]
fn e3_partial_zeroing_then_clean_end() {
    let d = tempfile::tempdir().unwrap();
    let x;
    {
        let (mut w, _) = Wal::open(d.path(), cfg()).unwrap();
        w.append(&[1u8; 100]).unwrap();
        w.commit().unwrap();
        x = 64 + framed(100);
        for i in 0..40u8 { w.append(&[i + 2; 1000]).unwrap(); } // 2..=41
        w.commit().unwrap();
    }
    // Emulate: torn record 2, records 3..=10 region garbage (so forward scan sees nothing),
    // recovery started zeroing and got through the first 16 KiB only.
    let f = seg(d.path());
    f.write_all_at(&vec![0u8; 16 * 1024], x).unwrap();
    drop(f);
    let (w, rep) = Wal::open(d.path(), cfg()).unwrap();
    let mut tail = vec![0u8; (SEG - x) as usize];
    seg(d.path()).read_exact_at(&mut tail, x).unwrap();
    eprintln!("E3: durable={:?} tail={:?} nonzero bytes past write_offset={}", rep.durable_lsn, rep.tail_state,
        tail.iter().filter(|&&b| b != 0).count());
    drop(w);
    let _ = WalError::Poisoned;
}
