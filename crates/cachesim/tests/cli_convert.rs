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
/// 544-token block); a Mooncake trace converted at 544 expands to KV and
/// recurrent-state objects of the sizes in the README, and one converted at
/// 256 is refused with the length to use.
#[test]
fn kv_expand_of_a_hybrid_follows_the_mooncake_chunk_length() {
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
    for (chunk, valid) in [("544", true), ("256", false)] {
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
        assert_eq!(ok, valid, "{err}");
        let out = d.join(format!("obj{chunk}.parquet"));
        if valid {
            let mut sizes: Vec<u32> = TraceReader::open(&out)
                .unwrap()
                .map(|e| e.unwrap().obj_size)
                .collect();
            sizes.sort_unstable();
            sizes.dedup();
            assert_eq!(sizes, [13_369_344, 39_794_688]);
        } else {
            assert!(
                err.contains("is not a multiple of 544")
                    && err.contains("convert -f mooncake --chunk-tokens 544"),
                "{err}"
            );
            assert!(!out.exists());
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

/// `kv tiers` refuses hybrid models, so a filtered file is refused for one.
/// The error is about the geometry and not about the chunk length.
#[test]
fn kv_expand_of_a_filtered_trace_reports_the_geometry() {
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
    let convert = ["convert", "-f", "mooncake", "-i", trace, "-o", "r.parquet"];
    let (ok, err) = run(d, &convert);
    assert!(ok, "{err}");
    let tiers = "kv tiers -i r.parquet -o f.parquet --kv-bytes-per-token 24576 \
                 --gpu-capacity-tokens 0";
    let (ok, err) = run(d, &tiers.split(' ').collect::<Vec<_>>());
    assert!(ok, "{err}");
    let expand = ["kv", "expand", "-i", "f.parquet", "-o", "o.parquet"];
    let (ok, err) = run(d, &[&expand[..], &["--model-config", cfg]].concat());
    assert!(!ok, "{err}");
    assert!(err.contains("was filtered for"), "{err}");
    assert!(!err.contains("is not a multiple of"), "{err}");
    assert!(!d.join("o.parquet").exists());
}
