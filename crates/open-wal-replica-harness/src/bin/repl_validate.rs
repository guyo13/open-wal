//! `repl_validate` — run the harness validator on stopped directories by hand.
//!
//! ```text
//! repl_validate --primary-dir P --ledger L --seed S \
//!     --replica name:dir:proxyfile [--replica …] [--archive name] \
//!     [--segment-size N] [--max-record-size N] [--quiesced] [--max-lag-none] \
//!     [--reseed-driven name] [--reseeded name:s] [--hold name:s]
//! ```
//! Exit codes: `0` PASS, `1` FAIL, `4` HARNESS-ERROR (and `2` for bad
//! arguments is avoided: bad arguments are HARNESS-ERROR too).

use std::path::PathBuf;

use open_wal::WalConfig;
use open_wal_replica_harness::cli::Args;
use open_wal_replica_harness::exit;
use open_wal_replica_harness::validate::{Input, ReplicaInput, validate};

fn run() -> Result<i32, String> {
    let a = Args::parse(std::env::args().skip(1), &["quiesced", "max-lag-none"])?;
    a.only(&[
        "primary-dir",
        "ledger",
        "seed",
        "replica",
        "archive",
        "segment-size",
        "max-record-size",
        "quiesced",
        "max-lag-none",
        "reseed-driven",
        "reseeded",
        "hold",
    ])?;
    // `name:lsn` options (RM7b, rule 6).
    let named = |opt: &str, name: &str| -> Result<Option<u64>, String> {
        for v in a.all(opt) {
            let (n, lsn) = v
                .split_once(':')
                .ok_or_else(|| format!("--{opt} '{v}' is not name:lsn"))?;
            if n == name {
                return lsn
                    .parse()
                    .map(Some)
                    .map_err(|_| format!("--{opt} '{v}': bad LSN"));
            }
        }
        Ok(None)
    };
    let archives = a.all("archive");
    let mut replicas = Vec::new();
    for r in a.all("replica") {
        let p: Vec<&str> = r.splitn(3, ':').collect();
        let [name, dir, proxy] = p.as_slice() else {
            return Err(format!("--replica '{r}' is not name:dir:proxyfile"));
        };
        replicas.push(ReplicaInput {
            name: (*name).to_owned(),
            dir: PathBuf::from(dir),
            proxy_file: PathBuf::from(proxy),
            archive: archives.iter().any(|a| a == name),
            base: 1,
            reseed_driven: a.all("reseed-driven").iter().any(|n| n == name),
            reseeded_at: named("reseeded", name)?,
            hold_at_end: named("hold", name)?,
        });
    }
    for n in archives {
        if !replicas.iter().any(|r| &r.name == n) {
            return Err(format!("--archive '{n}' names no --replica"));
        }
    }
    let input = Input {
        primary_dir: PathBuf::from(a.req("primary-dir")?),
        ledger: PathBuf::from(a.req("ledger")?),
        replicas,
        seed: a.opt("seed")?.ok_or("--seed is required")?,
        wal_config: WalConfig {
            segment_size: a.get("segment-size", 64 * 1024)?,
            max_record_size: a.get("max-record-size", 512)?,
        },
        quiesced: a.flag("quiesced"),
        never_gives_up: a.flag("max-lag-none"),
    };
    let report = validate(&input);
    print!("{}", report.summary());
    Ok(report.verdict.code())
}

fn main() {
    match run() {
        Ok(code) => std::process::exit(code),
        Err(e) => {
            eprintln!("repl_validate: {e}");
            std::process::exit(exit::HARNESS_ERROR);
        }
    }
}
