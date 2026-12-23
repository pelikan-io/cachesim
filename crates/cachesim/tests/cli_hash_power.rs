//! Runs the `cachesim` binary: segcache's derived hash power and the
//! warning for failed inserts.

use std::path::Path;
use std::process::{Command, Output};

fn cachesim(dir: &Path, args: &str) -> Output {
    let out = Command::new(env!("CARGO_BIN_EXE_cachesim"))
        .current_dir(dir)
        .args(args.split(' '))
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{args}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// 50,000 distinct 64-byte objects, each requested once. A power 16 table
/// (65,536 slots) refuses hundreds: each key may use one of two 8-slot
/// buckets, and at this load both are often full. A power 18 table has room,
/// and so does a 16 MiB heap.
fn distinct_trace() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    cachesim(
        dir.path(),
        "gen sequential -o t.parquet --op get --count 50000 --size 64",
    );
    dir
}

/// The `insert failures:` count `simulate` prints on stdout.
fn failures(stdout: &str) -> u64 {
    let line = stdout
        .lines()
        .find(|l| l.trim_start().starts_with("insert failures:"))
        .unwrap();
    line.split_whitespace().last().unwrap().parse().unwrap()
}

#[test]
fn simulate_derives_the_hash_power_and_warns_only_on_failures() {
    let dir = distinct_trace();

    // 16 MiB / 64 is 2^18: no insert fails and nothing is warned.
    let run = cachesim(dir.path(), "simulate -t t.parquet -c 16M segcache");
    let (out, err) = (text(&run.stdout), text(&run.stderr));
    assert!(
        err.contains("hash power:    18 (derived from the cache size)"),
        "{err}"
    );
    assert_eq!(failures(&out), 0, "{out}");
    assert!(!err.contains("warning"), "{err}");

    // An explicit power is used as given; the table is full.
    let run = cachesim(
        dir.path(),
        "simulate -t t.parquet -c 16M segcache --hash-power 16",
    );
    let (out, err) = (text(&run.stdout), text(&run.stderr));
    assert!(err.contains("hash power:    16 (--hash-power)"), "{err}");
    let failed = failures(&out);
    assert!(failed > 100, "{out}");
    assert!(
        err.contains(&format!("warning: {failed} of 50000 inserts failed")),
        "{err}"
    );
    assert!(
        err.contains(&format!("{failed} found no free hash table slot")),
        "{err}"
    );
    assert!(err.contains("larger --hash-power"), "{err}");
    assert!(!err.contains("another reason"), "{err}");
}

/// Objects larger than a segment fail for a reason the hash power does not
/// fix, and the warning says so without claiming the table was full.
#[test]
fn the_warning_names_other_causes() {
    let dir = tempfile::tempdir().unwrap();
    cachesim(
        dir.path(),
        "gen sequential -o t.parquet --op get --count 10 --size 4096",
    );
    let run = cachesim(dir.path(), "simulate -t t.parquet -c 1M segcache -s 1024");
    let (out, err) = (text(&run.stdout), text(&run.stderr));
    assert_eq!(failures(&out), 10, "{out}");
    assert!(
        err.contains("warning: 10 of 10 inserts failed (100.00%)"),
        "{err}"
    );
    assert!(err.contains("10 failed for another reason"), "{err}");
    assert!(!err.contains("hash table slot"), "{err}");
}

/// `mrc` derives the power for each size, and warns for exactly the sizes
/// whose `insert_failures` column is nonzero. 1 MiB is one segment, so its
/// inserts fail for a reason other than the hash table.
#[test]
fn mrc_derives_per_size() {
    let dir = distinct_trace();
    let sizes = [(1usize << 20, 16), (16 << 20, 18), (32 << 20, 19)];
    for (args, explicit) in [("", false), (" --hash-power 16", true)] {
        let run = cachesim(
            dir.path(),
            &format!("mrc -t t.parquet -s 1M,16M,32M segcache{args}"),
        );
        let (out, err) = (text(&run.stdout), text(&run.stderr));
        for (size, derived) in sizes {
            let expect = if explicit {
                format!("mrc: {size} bytes, hash power 16 (--hash-power)")
            } else {
                format!("mrc: {size} bytes, hash power {derived} (derived from the cache size)")
            };
            assert!(err.contains(&expect), "{expect}: {err}");
        }
        let failing: Vec<String> = out
            .lines()
            .skip(1)
            .filter(|l| l.split_whitespace().last() != Some("0"))
            .map(|l| l.split_whitespace().next().unwrap().to_string())
            .collect();
        let warned: Vec<String> = err
            .lines()
            .filter_map(|l| l.strip_prefix("warning: "))
            .map(|l| {
                let size = l.split("at cache size ").nth(1).unwrap();
                size.split(' ').next().unwrap().to_string()
            })
            .collect();
        assert_eq!(warned, failing, "{out}{err}");
        let at_32m = failing.contains(&(32usize << 20).to_string());
        let at_16m = failing.contains(&(16usize << 20).to_string());
        assert_eq!((at_16m, at_32m), (explicit, explicit), "{out}");
    }
}
