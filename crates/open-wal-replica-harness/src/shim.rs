//! The RM7b preload shim (`shim/rm7b_preload.c`; kickoff J, spec §15.8.1):
//! compiling it and building its environment. See the C file for the modes
//! and targets.

use std::path::{Path, PathBuf};
use std::process::Command;

/// The shim's source, compiled into the tests so that no path to the
/// repository is needed at run time.
pub const SOURCE: &str = include_str!("../shim/rm7b_preload.c");

/// Compile the shim into `dir` with `cc` (once: an existing `.so` newer
/// builds are not checked, the file is rewritten on every call from a new
/// process). `Err` is a HARNESS-ERROR: no `cc`, or it failed.
pub fn build(dir: &Path) -> Result<PathBuf, String> {
    std::fs::create_dir_all(dir).map_err(|e| format!("shim: create {}: {e}", dir.display()))?;
    let pid = std::process::id();
    let src = dir.join(format!("rm7b_preload.{pid}.c"));
    let tmp = dir.join(format!("rm7b_preload.{pid}.so.tmp"));
    let so = dir.join(format!("rm7b_preload.{pid}.so"));
    if so.exists() {
        return Ok(so);
    }
    std::fs::write(&src, SOURCE).map_err(|e| format!("shim: write source: {e}"))?;
    let out = Command::new("cc")
        .args(["-shared", "-fPIC", "-O2", "-o"])
        .arg(&tmp)
        .arg(&src)
        .arg("-ldl")
        .output()
        .map_err(|e| format!("shim: cannot run cc: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "shim: cc failed: {}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    std::fs::rename(&tmp, &so).map_err(|e| format!("shim: rename: {e}"))?;
    let _ = std::fs::remove_file(&src);
    Ok(so)
}

/// The environment that arms the shim in a child: `LD_PRELOAD`, `RM7B_SHIM`
/// and `RM7B_MARKER`. The marker file is removed first.
#[must_use]
pub fn env(so: &Path, spec: &str, marker: &Path) -> Vec<(String, String)> {
    let _ = std::fs::remove_file(marker);
    vec![
        ("LD_PRELOAD".to_owned(), so.display().to_string()),
        ("RM7B_SHIM".to_owned(), spec.to_owned()),
        ("RM7B_MARKER".to_owned(), marker.display().to_string()),
    ]
}

/// What a `hold` / `eio` marker file says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Marker {
    /// `hold` or `eio`.
    pub mode: String,
    /// The segment file name.
    pub file: String,
    /// The per-file count at which the shim fired.
    pub count: u64,
    /// The global `.wal` sync count at which it fired.
    pub global: u64,
}

/// Read a marker file; `None` if it does not exist (yet) or is malformed.
#[must_use]
pub fn read_marker(path: &Path) -> Option<Marker> {
    let s = std::fs::read_to_string(path).ok()?;
    let l = crate::files::Line::parse(&format!("marker {}", s.trim()))?;
    Some(Marker {
        mode: l.get("mode")?.to_owned(),
        file: l.get("file")?.to_owned(),
        count: l.u64("count")?,
        global: l.u64("global")?,
    })
}
