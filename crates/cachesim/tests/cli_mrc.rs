//! Runs the `cachesim` binary's `mrc` command.

use std::path::Path;
use std::process::{Command, Output};

fn cachesim(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_cachesim"))
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap()
}

/// A size the engine cannot use is refused before the first simulation: no
/// table row is printed and no file is left beside the trace.
#[test]
fn mrc_refuses_unusable_sizes_before_simulating() {
    let dir = tempfile::tempdir().unwrap();
    let gen = "gen zipf -o t.parquet --op get --keys 100 --theta 0.9 --requests 1000 --size 200";
    let made = cachesim(dir.path(), &gen.split(' ').collect::<Vec<_>>());
    assert!(
        made.status.success(),
        "{}",
        String::from_utf8_lossy(&made.stderr)
    );
    for (sizes, engine, message) in [
        ("2M,1536K", "segcache", "--segment-size"),
        ("2M,0", "segcache", "--segment-size"),
        ("1M,63", "cuckoo", "--item-size"),
        ("1M,99999999999G", "oracle", "too large"),
    ] {
        let run = cachesim(
            dir.path(),
            &[
                "mrc",
                "-t",
                "t.parquet",
                "-s",
                sizes,
                "--csv",
                "o.csv",
                engine,
            ],
        );
        let stderr = String::from_utf8_lossy(&run.stderr);
        assert_eq!(run.status.code(), Some(1), "{sizes} {engine}: {stderr}");
        assert!(
            stderr.contains("bad --sizes") && stderr.contains(message),
            "{stderr}"
        );
        assert!(run.stdout.is_empty(), "{sizes} {engine}");
        let files: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|f| f.unwrap().file_name())
            .collect();
        assert_eq!(files, ["t.parquet"], "{sizes} {engine}");
    }
}
