//! The seed generator (kickoff R: "seed corpora built from genuine frames (a
//! small generator test that writes them)").
//!
//! `seeds/<target>/<name>` are permanent inputs: every fuzz run and every
//! smoke reads them next to `corpus/<target>/`, so `cargo fuzz cmin` (which
//! rewrites `corpus/` only) can never drop a shape that must stay.
//!
//! `cargo test` checks the directory holds exactly what this file generates.
//! `WRITE_SEEDS=1 cargo test` rewrites it.

use std::collections::BTreeMap;
use std::path::PathBuf;

use open_wal_replica::wire;

use crate::mscript::{self, MOp, MPick};
use crate::peer::{self, Cfg, Len, Pick, Script, Start, Step};
use crate::refwire::{self, RefFrame};

type Seeds = BTreeMap<&'static str, Vec<u8>>;

fn frame(f: &RefFrame<'_>) -> Vec<u8> {
    let mut b = Vec::new();
    refwire::encode(f, &mut b);
    b
}

fn payload(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i * 31 + 7) as u8).collect()
}

/// R-F1: genuine frames of every type, a whole session's stream, and the
/// near-misses a decoder must refuse.
fn wire_decode() -> Seeds {
    let mut s = Seeds::new();
    let p0 = payload(0);
    let p1 = payload(1);
    let p64 = payload(64);
    let p65 = payload(65);
    let p1000 = payload(1000);
    let p4096 = payload(4096);
    let long = "m".repeat(refwire::MAX_ERR_MSG);
    s.insert(
        "hello",
        frame(&RefFrame::Hello {
            ver: 1,
            id: 7,
            durable: 42,
        }),
    );
    s.insert(
        "serving",
        frame(&RefFrame::Serving {
            from: 43,
            oldest: 1,
        }),
    );
    s.insert("reseed", frame(&RefFrame::Reseed { oldest: 1000 }));
    s.insert(
        "record_empty",
        frame(&RefFrame::Record {
            lsn: 1,
            payload: &p0,
        }),
    );
    s.insert(
        "record_1",
        frame(&RefFrame::Record {
            lsn: 2,
            payload: &p1,
        }),
    );
    s.insert(
        "record_64",
        frame(&RefFrame::Record {
            lsn: 3,
            payload: &p64,
        }),
    );
    s.insert(
        "record_65",
        frame(&RefFrame::Record {
            lsn: 4,
            payload: &p65,
        }),
    );
    s.insert(
        "record_1000",
        frame(&RefFrame::Record {
            lsn: 5,
            payload: &p1000,
        }),
    );
    s.insert(
        "record_4096",
        frame(&RefFrame::Record {
            lsn: u64::MAX,
            payload: &p4096,
        }),
    );
    s.insert("ack", frame(&RefFrame::Ack { durable: u64::MAX }));
    s.insert("heartbeat", frame(&RefFrame::Heartbeat { durable: 0 }));
    s.insert("err_empty", frame(&RefFrame::Err { code: 4, msg: "" }));
    s.insert(
        "err_text",
        frame(&RefFrame::Err {
            code: 1,
            msg: "expected 5, got 9",
        }),
    );
    s.insert(
        "err_utf8",
        frame(&RefFrame::Err {
            code: 3,
            msg: "é ✓",
        }),
    );
    s.insert(
        "err_max",
        frame(&RefFrame::Err {
            code: 2,
            msg: &long,
        }),
    );

    // A replica → primary stream and a primary → replica stream.
    let mut r2p = frame(&RefFrame::Hello {
        ver: 1,
        id: 7,
        durable: 0,
    });
    r2p.extend(frame(&RefFrame::Ack { durable: 4 }));
    r2p.extend(frame(&RefFrame::Heartbeat { durable: 4 }));
    r2p.extend(frame(&RefFrame::Ack { durable: 8 }));
    r2p.extend(frame(&RefFrame::Err {
        code: 1,
        msg: "contiguity",
    }));
    s.insert("stream_r2p", r2p);
    let mut p2r = frame(&RefFrame::Serving { from: 1, oldest: 1 });
    for lsn in 1..=6u64 {
        let p = payload((lsn * 9) as usize);
        p2r.extend(frame(&RefFrame::Record { lsn, payload: &p }));
    }
    p2r.extend(frame(&RefFrame::Heartbeat { durable: 6 }));
    s.insert("stream_p2r", p2r.clone());
    // The same stream cut inside its last frame, and inside a length prefix.
    s.insert("stream_cut_in_frame", p2r[..p2r.len() - 5].to_vec());
    s.insert("stream_cut_in_prefix", p2r[..p2r.len() - 11].to_vec());

    // Near-misses.
    let mut bad = frame(&RefFrame::Record {
        lsn: 9,
        payload: &p64,
    });
    let n = bad.len();
    bad[n - 1] ^= 0x40;
    s.insert("bad_crc_payload", bad);
    let mut bad = frame(&RefFrame::Record {
        lsn: 9,
        payload: &p1,
    });
    bad[5] ^= 1; // the LSN
    s.insert("bad_crc_lsn", bad);
    let mut two = frame(&RefFrame::Record {
        lsn: 1,
        payload: &p1,
    });
    let mut bad = frame(&RefFrame::Record {
        lsn: 2,
        payload: &p1,
    });
    bad[13] ^= 0x80; // the CRC itself
    two.extend(bad);
    s.insert("good_then_bad_crc", two);
    // A RECORD whose CRC field is a correct CRC-32C of the LSN alone: a
    // decoder that leaves the payload out of the checksum accepts it (R9).
    let mut bad = frame(&RefFrame::Record {
        lsn: 9,
        payload: &p64,
    });
    bad[13..17].copy_from_slice(&crc32c::crc32c(&9u64.to_le_bytes()).to_le_bytes());
    s.insert("bad_crc_covers_lsn_only", bad);
    s.insert("len_zero", 0u32.to_le_bytes().to_vec());
    s.insert("len_max", u32::MAX.to_le_bytes().to_vec());
    for (name, max) in [
        ("len_over_0", 0u32),
        ("len_over_64", 64),
        ("len_over_4096", 4096),
    ] {
        s.insert(
            name,
            ((refwire::max_len(max) + 1) as u32).to_le_bytes().to_vec(),
        );
    }
    s.insert(
        "len_at_limit_4096",
        (refwire::max_len(4096) as u32).to_le_bytes().to_vec(),
    );
    s.insert("unknown_type", vec![9, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0, 0]);
    s.insert("type_zero", vec![1, 0, 0, 0, 0]);
    s.insert(
        "ack_9_byte_body",
        [&[10u8, 0, 0, 0, 5][..], &[0; 9]].concat(),
    );
    s.insert(
        "hello_17_byte_body",
        [&[18u8, 0, 0, 0, 1][..], &[0; 17]].concat(),
    );
    s.insert(
        "record_11_byte_body",
        [&[12u8, 0, 0, 0, 4][..], &[0; 11]].concat(),
    );
    s.insert("err_unknown_code", vec![3, 0, 0, 0, 7, 99, 0]);
    s.insert("err_code_zero", vec![3, 0, 0, 0, 7, 0, 0]);
    s.insert("err_not_utf8", vec![5, 0, 0, 0, 7, 1, 0, 0xFF, 0xFE]);
    s.insert("err_one_byte_body", vec![2, 0, 0, 0, 7, 1]);
    let over = "x".repeat(refwire::MAX_ERR_MSG + 1);
    s.insert(
        "err_msg_too_long",
        frame(&RefFrame::Err {
            code: 1,
            msg: &over,
        }),
    );
    s
}

fn cfg(batch: u8) -> Cfg {
    Cfg {
        batch_records: batch,
        short_interval: false,
        large_records: false,
        start: Start::Fresh,
    }
}

const SERVE: Step = Step::Serving {
    from: Pick::Next,
    oldest: 1,
};

fn rec(len: Len, fill: u8) -> Step {
    Step::Record {
        lsn: Pick::Next,
        len,
        fill,
    }
}

/// R-F2: one script per thing a hostile primary can do.
fn receiver_peer() -> Seeds {
    let mut s = Seeds::new();
    let mut put = |name: &'static str, cfg: Cfg, steps: Vec<Step>| {
        s.insert(name, peer::encode(&Script { cfg, steps }));
    };
    let ten: Vec<Step> = (0..10u8).map(|i| rec(Len::Frac(i * 23), i)).collect();
    put(
        "stream_batch_4",
        cfg(4),
        [vec![SERVE], ten.clone(), vec![Step::Close]].concat(),
    );
    put(
        "stream_batch_1",
        cfg(1),
        [vec![SERVE], ten.clone()].concat(),
    );
    put(
        "stream_batch_8_no_close",
        cfg(8),
        [vec![SERVE], ten.clone()].concat(),
    );
    put(
        "two_sessions",
        cfg(3),
        [
            vec![SERVE],
            ten[..5].to_vec(),
            vec![Step::Close, SERVE],
            ten[5..].to_vec(),
        ]
        .concat(),
    );
    put(
        "bad_crc_mid_batch",
        cfg(4),
        vec![
            SERVE,
            rec(Len::Eight, 1),
            rec(Len::Max, 2),
            Step::BadCrc {
                len: Len::Eight,
                fill: 3,
                at: 200,
                mask: 0x10,
            },
            SERVE,
            rec(Len::One, 4),
        ],
    );
    put(
        "bad_crc_in_lsn_and_crc_fields",
        cfg(2),
        vec![
            SERVE,
            rec(Len::Zero, 1),
            Step::BadCrc {
                len: Len::Zero,
                fill: 0,
                at: 0,
                mask: 1,
            },
            SERVE,
            rec(Len::Zero, 1),
            Step::BadCrc {
                len: Len::Eight,
                fill: 0,
                at: 9,
                mask: 0x80,
            },
        ],
    );
    for (name, pick) in [
        ("record_gap", Pick::Gap),
        ("record_duplicate", Pick::Dup),
        ("record_lsn_zero", Pick::Zero),
        ("record_lsn_max", Pick::Max),
        ("record_lsn_far", Pick::Abs(1 << 40)),
    ] {
        put(
            name,
            cfg(4),
            vec![
                SERVE,
                rec(Len::Eight, 1),
                rec(Len::Eight, 2),
                Step::Record {
                    lsn: pick,
                    len: Len::Eight,
                    fill: 3,
                },
                SERVE,
                rec(Len::Eight, 4),
                Step::Close,
            ],
        );
    }
    for (name, pick) in [
        ("serving_duplicate", Pick::Dup),
        ("serving_gap", Pick::Gap),
        ("serving_zero", Pick::Zero),
        ("serving_far", Pick::Abs(77_000)),
    ] {
        put(
            name,
            cfg(1),
            vec![
                Step::Serving {
                    from: pick,
                    oldest: 0,
                },
                SERVE,
                rec(Len::One, 9),
            ],
        );
    }
    put(
        "record_before_serving",
        cfg(1),
        vec![rec(Len::One, 1), SERVE, rec(Len::One, 1)],
    );
    put(
        "serving_twice",
        cfg(1),
        vec![SERVE, rec(Len::One, 1), SERVE],
    );
    put(
        "reseed_required",
        cfg(1),
        vec![Step::Reseed(200), SERVE, rec(Len::One, 1)],
    );
    put(
        "reseed_mid_stream",
        cfg(4),
        vec![SERVE, rec(Len::One, 1), Step::Reseed(9)],
    );
    put(
        "err_before_serving",
        cfg(1),
        vec![Step::Err {
            code: 4,
            msg_len: 12,
        }],
    );
    put(
        "err_mid_stream",
        cfg(4),
        vec![
            SERVE,
            rec(Len::One, 1),
            Step::Err {
                code: 1,
                msg_len: 0,
            },
            SERVE,
        ],
    );
    put(
        "err_unknown_code",
        cfg(4),
        vec![
            SERVE,
            rec(Len::One, 1),
            Step::Err {
                code: 5,
                msg_len: 3,
            },
        ],
    );
    put(
        "hello_from_primary",
        cfg(4),
        vec![SERVE, rec(Len::One, 1), Step::Hello],
    );
    put(
        "ack_from_primary",
        cfg(4),
        vec![SERVE, rec(Len::One, 1), Step::Ack(1)],
    );
    put(
        "heartbeats",
        cfg(3),
        vec![
            SERVE,
            Step::Heartbeat(0),
            rec(Len::Eight, 1),
            Step::Heartbeat(9),
            rec(Len::Eight, 2),
            rec(Len::Eight, 3),
            Step::Heartbeat(3),
            rec(Len::Eight, 4),
            Step::Close,
        ],
    );
    put("heartbeat_before_serving", cfg(1), vec![Step::Heartbeat(0)]);
    put(
        "oversize_record_small",
        cfg(4),
        vec![
            SERVE,
            rec(Len::Max, 1),
            rec(Len::Over, 2),
            SERVE,
            rec(Len::Max, 3),
        ],
    );
    let large = Cfg {
        large_records: true,
        ..cfg(2)
    };
    put(
        "oversize_record_large",
        large,
        vec![SERVE, rec(Len::Max, 1), rec(Len::Over, 2)],
    );
    put(
        "large_records_roll_segments",
        large,
        [
            vec![SERVE],
            (0..9u8).map(|i| rec(Len::Max, i)).collect(),
            vec![Step::Close, SERVE],
        ]
        .concat(),
    );
    put(
        "truncated_then_more",
        cfg(2),
        vec![
            SERVE,
            rec(Len::Eight, 1),
            Step::Truncated {
                len: Len::Max,
                fill: 2,
                keep: 30,
            },
            rec(Len::Eight, 3),
            rec(Len::Eight, 4),
            Step::Close,
            SERVE,
            rec(Len::Eight, 5),
        ],
    );
    put(
        "truncated_in_prefix_then_close",
        cfg(2),
        vec![
            SERVE,
            rec(Len::Eight, 1),
            Step::Truncated {
                len: Len::Eight,
                fill: 2,
                keep: 1,
            },
            Step::Close,
        ],
    );
    put(
        "garbage",
        cfg(2),
        vec![
            SERVE,
            rec(Len::Eight, 1),
            Step::Garbage(vec![0xFF; 9]),
            SERVE,
            rec(Len::Eight, 2),
        ],
    );
    put(
        "garbage_zero_length_frame",
        cfg(2),
        vec![SERVE, Step::Garbage(vec![0, 0, 0, 0])],
    );
    put(
        "garbage_first",
        cfg(2),
        vec![Step::Garbage(vec![1, 0, 0, 0, 200]), SERVE],
    );
    put(
        "garbage_half_prefix_then_frames",
        cfg(2),
        vec![
            SERVE,
            Step::Garbage(vec![9, 0]),
            Step::Heartbeat(1),
            Step::Heartbeat(2),
        ],
    );
    put(
        "close_only",
        cfg(1),
        vec![Step::Close, Step::Close, SERVE, Step::Close],
    );
    let short = Cfg {
        short_interval: true,
        ..cfg(8)
    };
    put(
        "short_interval_timer_commits",
        short,
        vec![
            SERVE,
            rec(Len::Eight, 1),
            Step::Pause,
            rec(Len::Eight, 2),
            rec(Len::Eight, 3),
            Step::Pause,
            Step::Heartbeat(0),
            rec(Len::Eight, 4),
            Step::Close,
        ],
    );
    put(
        "short_interval_truncated_across_a_timeout",
        short,
        vec![
            SERVE,
            rec(Len::Eight, 1),
            Step::Truncated {
                len: Len::Max,
                fill: 2,
                keep: 9,
            },
            Step::Pause,
            Step::Pause,
            Step::Close,
        ],
    );
    let seeded = Cfg {
        start: Start::Seeded(200),
        ..cfg(2)
    };
    put(
        "seeded_at_200",
        seeded,
        [vec![SERVE], ten[..4].to_vec(), vec![Step::Close, SERVE]].concat(),
    );
    put(
        "seeded_serving_from_1",
        seeded,
        vec![
            Step::Serving {
                from: Pick::Abs(1),
                oldest: 1,
            },
            SERVE,
            rec(Len::One, 1),
        ],
    );
    // The end of the LSN space: the last record is u64::MAX, then nothing fits.
    let end = Cfg {
        start: Start::Seeded(u64::MAX - 3),
        ..cfg(2)
    };
    put(
        "lsn_space_ends",
        end,
        vec![
            SERVE,
            rec(Len::Eight, 1),
            rec(Len::Eight, 2),
            rec(Len::Eight, 3),
            rec(Len::Eight, 4),
            SERVE,
            Step::Close,
        ],
    );
    let last = Cfg {
        start: Start::Seeded(u64::MAX - 1),
        ..cfg(1)
    };
    put(
        "lsn_space_last_record",
        last,
        vec![
            SERVE,
            rec(Len::One, 1),
            Step::Heartbeat(0),
            Step::Close,
            SERVE,
        ],
    );
    s
}

/// R-F3: the directed scripts of `tests/model_oracle.rs`, without their
/// `ExpectFullBound` steps (an assertion with preconditions, not an op).
fn model() -> Seeds {
    use MOp::*;
    const A: MOp = Append(8);
    let mut s = Seeds::new();
    let mut put = |name: &'static str, ops: &[MOp]| {
        s.insert(name, mscript::encode(ops));
    };
    put(
        "d01_ring_streaming",
        &[A, Commit, Settle, A, A, Commit, Settle],
    );
    put(
        "d02_ring_overflow",
        &[A, Commit, Settle, Burst(20), Settle, A, Commit, Settle],
    );
    put(
        "d03_stranded_replica_reseeded",
        &[
            A,
            Commit,
            Settle,
            Partition(1),
            Burst(20),
            Burst(20),
            Settle,
            CheckpointRaw(0),
            Heal(1),
            Settle,
            Reseed(1, MPick::Highest),
            A,
            Commit,
            Settle,
        ],
    );
    put(
        "d04_reseed_keeps_the_log",
        &[
            A,
            Commit,
            Settle,
            Reseed(0, MPick::Lowest),
            A,
            Commit,
            Settle,
        ],
    );
    put(
        "d05_reseed_at_the_boundary",
        &[
            A,
            Commit,
            Settle,
            Partition(1),
            Burst(20),
            Burst(20),
            Settle,
            CheckpointRaw(0),
            Reseed(1, MPick::Lowest),
            Heal(1),
            A,
            Commit,
            Settle,
        ],
    );
    put(
        "d06_primary_crash",
        &[A, Commit, Settle, A, A, PrimaryCrash, A, Commit, Settle],
    );
    put(
        "d07_replica_restart",
        &[A, Commit, Settle, ReplicaRestart(0), A, Commit, Settle],
    );
    put(
        "d08_partition_heal",
        &[A, Commit, Settle, Partition(0), A, Commit, Heal(0), Settle],
    );
    put(
        "d09_bounded_checkpoint",
        &[
            Burst(20),
            Burst(20),
            Settle,
            CheckpointBounded(0, 0),
            A,
            Commit,
            Settle,
        ],
    );
    put(
        "d10_hold_pins_the_checkpoint",
        &[
            A,
            Commit,
            Settle,
            Partition(1),
            Burst(20),
            Burst(20),
            Settle,
            CheckpointRaw(0),
            Heal(1),
            Settle,
            Partition(1),
            Reseed(1, MPick::Highest),
            Burst(20),
            Burst(20),
            Settle,
            Wait(50),
            Poll,
            CheckpointBounded(0, 0),
            Heal(1),
            Settle,
        ],
    );
    put(
        "d11_absent_replica_pins",
        &[
            A,
            Commit,
            Settle,
            Partition(1),
            Burst(20),
            Burst(20),
            Settle,
            Wait(50),
            Poll,
            CheckpointBounded(0, 0),
            Heal(1),
            Settle,
        ],
    );
    put(
        "d13_staged_record_not_shipped",
        &[A, Commit, Settle, A, Wait(50), Commit, Settle],
    );
    put(
        "d14_lost_staged_record",
        &[
            A,
            Commit,
            Settle,
            A,
            Wait(50),
            PrimaryCrash,
            Wait(30),
            Poll,
            Wait(30),
            Poll,
            Settle,
        ],
    );
    put(
        "d16_catch_up_then_live",
        &[
            A,
            Commit,
            Settle,
            Partition(0),
            Burst(24),
            Heal(0),
            Settle,
            A,
            Append(64),
            Append(0),
            Commit,
            Settle,
        ],
    );
    put(
        "d17_stranded_unprotected",
        &[
            A,
            Commit,
            Settle,
            Partition(1),
            Burst(20),
            Burst(20),
            Settle,
            CheckpointRaw(0),
            Heal(1),
            Settle,
            Burst(20),
            Settle,
            Wait(50),
            Poll,
            CheckpointBounded(0, 0),
            A,
            Commit,
            Settle,
        ],
    );
    put(
        "d19_snapshot_cap",
        &[
            Burst(20),
            Burst(20),
            Settle,
            CheckpointBounded(0, 6),
            CheckpointBounded(3, 0),
            A,
            Commit,
            Settle,
        ],
    );
    put(
        "mixed",
        &[
            Append(0),
            Append(1),
            Append(64),
            Append(33),
            Commit,
            Poll,
            Settle,
            Reseed(0, MPick::At(513)),
            CheckpointRaw(12),
            CheckpointBounded(4, 3),
            ReplicaRestart(1),
            Burst(9),
            Settle,
        ],
    );
    s
}

fn all() -> [(&'static str, Seeds); 3] {
    [
        ("wire_decode", wire_decode()),
        ("receiver_peer", receiver_peer()),
        ("model", model()),
    ]
}

fn dir(target: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("seeds")
        .join(target)
}

#[test]
fn seeds_on_disk_are_what_the_generator_writes() {
    let write = std::env::var_os("WRITE_SEEDS").is_some();
    for (target, seeds) in all() {
        let d = dir(target);
        if write {
            let _ = std::fs::remove_dir_all(&d);
            std::fs::create_dir_all(&d).unwrap();
            for (name, bytes) in &seeds {
                std::fs::write(d.join(name), bytes).unwrap();
            }
        }
        let mut on_disk: Vec<String> = std::fs::read_dir(&d)
            .unwrap_or_else(|e| panic!("{}: {e} (run WRITE_SEEDS=1 cargo test)", d.display()))
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        on_disk.sort();
        let want: Vec<String> = seeds.keys().map(|k| (*k).to_string()).collect();
        assert_eq!(
            on_disk, want,
            "{target}: stale seeds (run WRITE_SEEDS=1 cargo test)"
        );
        for (name, bytes) in &seeds {
            assert_eq!(
                &std::fs::read(d.join(name)).unwrap(),
                bytes,
                "{target}/{name} is stale (run WRITE_SEEDS=1 cargo test)"
            );
        }
    }
}

/// The frames in the `wire_decode` seeds are genuine: the crate's own decoder
/// accepts every one named as a frame, and its encoder writes the same bytes.
#[test]
fn wire_seeds_are_genuine_frames() {
    let seeds = wire_decode();
    let lim = wire::Limits::new(4096);
    for name in [
        "hello",
        "serving",
        "reseed",
        "record_empty",
        "record_1",
        "record_64",
        "record_65",
        "record_1000",
        "record_4096",
        "ack",
        "heartbeat",
        "err_empty",
        "err_text",
        "err_utf8",
        "err_max",
    ] {
        let bytes = &seeds[name];
        match wire::decode_frame(bytes, &lim) {
            Ok(wire::Decoded::Frame(f, n)) => {
                assert_eq!(n, bytes.len(), "{name}");
                let mut again = Vec::new();
                wire::encode_frame(&f, &mut again);
                assert_eq!(&again, bytes, "{name}");
            }
            other => panic!("{name}: {other:?}"),
        }
    }
    for name in ["bad_crc_payload", "bad_crc_lsn"] {
        assert!(matches!(
            wire::decode_frame(&seeds[name], &lim),
            Err(open_wal_replica::ReplError::WireCrc)
        ));
    }
}

/// The `bad_crc_covers_lsn_only` seed is the shape its name says: a RECORD
/// with a non-empty payload whose CRC field is `crc32c(lsn_le)`, which the
/// crate's decoder and the reference parser both refuse as a CRC error.
#[test]
fn lsn_only_crc_seed_is_refused_as_a_crc_error() {
    let seeds = wire_decode();
    let bytes = &seeds["bad_crc_covers_lsn_only"];
    let lsn: [u8; 8] = bytes[5..13].try_into().unwrap();
    assert_eq!(bytes[4], 4, "a RECORD frame");
    assert!(bytes.len() > 17, "a non-empty payload");
    assert_eq!(bytes[13..17], crc32c::crc32c(&lsn).to_le_bytes());
    assert_ne!(
        bytes[13..17],
        refwire::record_crc(u64::from_le_bytes(lsn), &bytes[17..]).to_le_bytes()
    );
    assert!(
        matches!(
            wire::decode_frame(bytes, &wire::Limits::new(4096)),
            Err(open_wal_replica::ReplError::WireCrc)
        ),
        "R9: a RECORD whose CRC covers the LSN alone must be rejected with WireCrc"
    );
    assert!(matches!(
        refwire::parse(bytes, 4096),
        refwire::Parsed::WireCrc
    ));
}

#[test]
fn script_formats_round_trip() {
    for (name, bytes) in receiver_peer() {
        let script = peer::decode(&bytes);
        assert_eq!(peer::encode(&script), bytes, "receiver_peer/{name}");
    }
    for (name, bytes) in model() {
        let ops = mscript::decode(&bytes);
        assert_eq!(mscript::encode(&ops), bytes, "model/{name}");
    }
}

/// Any bytes decode to a script that encodes and decodes to itself.
#[test]
fn arbitrary_bytes_decode_to_a_stable_script() {
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    for len in 0..400usize {
        let data: Vec<u8> = (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x >> 24) as u8
            })
            .collect();
        let s = peer::decode(&data);
        assert_eq!(peer::decode(&peer::encode(&s)), s);
        let ops = mscript::decode(&data);
        assert_eq!(mscript::decode(&mscript::encode(&ops)), ops);
    }
}
