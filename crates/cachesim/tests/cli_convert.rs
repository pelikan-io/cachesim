//! Runs the `cachesim` binary's `convert` command.

use std::process::Command;

use cachesim::trace::TraceReader;

#[test]
fn convert_meta_kv_uses_the_meta_importer() {
    let dir = tempfile::tempdir().unwrap();
    // Relative names with no directory, as in the README's examples.
    std::fs::write(
        dir.path().join("trace.csv"),
        "op_time,key,key_size,op,op_count,size,cache_hits,ttl,usecase,sub_usecase\n\
         1,000000000000000a,8,GET,3,5,0,0,1,1\n",
    )
    .unwrap();
    let run = Command::new(env!("CARGO_BIN_EXE_cachesim"))
        .current_dir(dir.path())
        .args(["convert", "-f", "meta-kv", "-i", "trace.csv"])
        .args(["-o", "trace.parquet"])
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let ids: Vec<u64> = TraceReader::open(dir.path().join("trace.parquet"))
        .unwrap()
        .map(|e| e.unwrap().obj_id)
        .collect();
    assert_eq!(ids, [0xa; 3]);
}

fn run(dir: &std::path::Path, args: &[&str]) -> (bool, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_cachesim"))
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// Qwen3-Next-80B at TP 1 needs 544-token chunks (a multiple of its
/// 544-token block); a Mooncake trace converted at 544 expands without a
/// chunk-length warning, and one converted at 256 is told to use 544.
#[test]
fn kv_expand_warning_follows_the_mooncake_chunk_length() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let trace = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/mooncake/trace.jsonl"
    );
    let cfg = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/models/qwen3-next-80b-a3b.json"
    );
    for (chunk, warned) in [("544", false), ("256", true)] {
        let req = format!("req{chunk}.parquet");
        let (ok, err) = run(
            d,
            &[
                "convert",
                "-f",
                "mooncake",
                "-i",
                trace,
                "-o",
                &req,
                "--chunk-tokens",
                chunk,
            ],
        );
        assert!(ok, "{err}");
        let (ok, err) = run(
            d,
            &[
                "kv",
                "expand",
                "-i",
                &req,
                "-o",
                &format!("obj{chunk}.parquet"),
                "--model-config",
                cfg,
                "--tp",
                "1",
            ],
        );
        assert!(ok, "{err}");
        assert_eq!(err.contains("warning: chunk_tokens"), warned, "{err}");
        if warned {
            assert!(
                err.contains("is not a multiple of 544")
                    && err.contains("convert -f mooncake --chunk-tokens 544"),
                "{err}"
            );
        }
    }
}

#[test]
fn convert_mooncake_refuses_an_odd_chunk_length() {
    let dir = tempfile::tempdir().unwrap();
    let trace = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/mooncake/trace.jsonl"
    );
    let (ok, err) = run(
        dir.path(),
        &[
            "convert",
            "-f",
            "mooncake",
            "-i",
            trace,
            "-o",
            "o.parquet",
            "--chunk-tokens",
            "545",
        ],
    );
    assert!(!ok && err.contains("even"), "{err}");
}
