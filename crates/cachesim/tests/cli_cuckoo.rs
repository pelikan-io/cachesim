//! Runs the `cachesim` binary's `simulate` and `mrc` with the cuckoo engine.

use std::path::Path;
use std::process::{Command, Output};

fn cachesim(dir: &Path, args: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_cachesim"))
        .current_dir(dir)
        .args(args.split(' '))
        .output()
        .unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// 1,000 GETs over 100 keys of 40 bytes: a cache of 1M holds every key, so
/// no insert displaces and a deep `--max-displace` costs nothing.
fn trace() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let made = cachesim(
        dir.path(),
        "gen zipf -o t.parquet --op get --keys 100 --theta 0.9 --requests 1000 --size 40",
    );
    assert!(made.status.success(), "{}", text(&made.stderr));
    dir
}

const WARNING: &str = "may not finish";

#[test]
fn simulate_refuses_a_cache_without_an_item() {
    let dir = trace();
    for args in [
        "-c 63 cuckoo",
        "-c 1M cuckoo --item-size 0",
        "-c 1M cuckoo --item-size 6",
    ] {
        let run = cachesim(dir.path(), &format!("simulate -t t.parquet {args}"));
        let stderr = text(&run.stderr);
        assert_eq!(run.status.code(), Some(1), "{args}: {stderr}");
        assert!(stderr.contains("--item-size"), "{args}: {stderr}");
        assert!(!stderr.contains("panicked"), "{args}: {stderr}");
        assert!(run.stdout.is_empty(), "{args}");
    }
    // The smallest item the crate accepts runs; every insert fails.
    let run = cachesim(
        dir.path(),
        "simulate -t t.parquet -c 7 cuckoo --item-size 7",
    );
    assert!(run.status.success(), "{}", text(&run.stderr));
}

#[test]
fn simulate_warns_above_depth_6() {
    let dir = trace();
    for (depth, warns) in [(None, false), (Some(6), false), (Some(7), true)] {
        let extra = depth.map_or(String::new(), |d| format!(" --max-displace {d}"));
        let run = cachesim(
            dir.path(),
            &format!("simulate -t t.parquet -c 1M cuckoo{extra}"),
        );
        let stderr = text(&run.stderr);
        assert!(run.status.success(), "{stderr}");
        assert_eq!(
            stderr.matches(WARNING).count(),
            warns as usize,
            "{depth:?}: {stderr}"
        );
        let shown = depth.unwrap_or(2);
        assert!(
            stderr.contains(&format!("max displace:    {shown}\n")),
            "{stderr}"
        );
    }
}

#[test]
fn mrc_warns_once_per_sweep() {
    let dir = trace();
    for (depth, count) in [(6, 0), (7, 1)] {
        let run = cachesim(
            dir.path(),
            &format!("mrc -t t.parquet -s 256K,512K,1M cuckoo --max-displace {depth}"),
        );
        let stderr = text(&run.stderr);
        assert!(run.status.success(), "{stderr}");
        assert_eq!(stderr.matches(WARNING).count(), count, "{depth}: {stderr}");
        assert_eq!(text(&run.stdout).lines().count(), 4, "{depth}");
    }
}

/// A cache of 2^63 bytes holds 2^57 items of 64 bytes: more than the builder
/// can allocate, which it panics on.
const HUGE: &str = "9223372036854775808";

#[test]
fn simulate_refuses_a_cache_larger_than_an_allocation() {
    let dir = trace();
    let run = cachesim(
        dir.path(),
        &format!("simulate -t t.parquet -c {HUGE} cuckoo"),
    );
    let stderr = text(&run.stderr);
    assert_eq!(run.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("--item-size"), "{stderr}");
    assert!(!stderr.contains("holds no item"), "{stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
    assert!(run.stdout.is_empty());
}

#[test]
fn mrc_refuses_a_cache_larger_than_an_allocation_before_any_run() {
    let dir = trace();
    let run = cachesim(
        dir.path(),
        &format!("mrc -t t.parquet -s 256K,{HUGE} cuckoo"),
    );
    let stderr = text(&run.stderr);
    assert_eq!(run.status.code(), Some(1), "{stderr}");
    assert!(stderr.contains("--item-size"), "{stderr}");
    assert!(!stderr.contains("panicked"), "{stderr}");
    assert!(run.stdout.is_empty(), "{}", text(&run.stdout));
    assert!(!stderr.contains("hit rate"), "{stderr}");
}
