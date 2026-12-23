//! Runs the `cachesim` binary's `kv tiers` command.

use std::path::Path;
use std::process::{Command, Output};

use cachesim::kvtrace::{Request, RequestReader, RequestWriter};
use cachesim::trace::{TraceEntry, TraceReader};

fn cachesim(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_cachesim"))
        .current_dir(dir)
        .args(args)
        .output()
        .unwrap()
}

fn ok(dir: &Path, args: &[&str]) -> String {
    let out = cachesim(dir, args);
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    assert!(out.status.success(), "{args:?}: {stderr}");
    stderr
}

fn entries(path: &Path) -> Vec<TraceEntry> {
    TraceReader::open(path)
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

fn fixture(name: &str) -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name)
}

/// 60 requests over 6 shared prefixes, half with a session id, so that the
/// session and prefix routers use several instances.
fn write_synthetic(path: &Path) {
    let mut w = RequestWriter::create(path, 256, 16).unwrap();
    for i in 0..60u64 {
        let prefix = i % 6;
        let chunks: Vec<u64> = (0..1 + i % 4).map(|j| prefix * 100 + j).collect();
        let mut r = Request::new(
            i as i64 * 1000,
            i,
            256 * chunks.len() as u32 + 10,
            5,
            chunks,
        );
        r.session_id = (i % 2 == 0).then_some(i % 7);
        w.write(&r).unwrap();
    }
    w.finish().unwrap();
}

const GEOMETRY: [&str; 2] = ["--kv-bytes-per-token", "1000"];

/// The zero-capacity control of docs/design/local-tiers.md, through the
/// CLI: with every local tier off, `kv expand` of the filtered trace has
/// the same rows as `kv expand` of the input, for every router with 1 and
/// 4 instances.
#[test]
fn zero_capacity_control_expands_to_the_same_rows() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let mooncake = fixture("mooncake/trace.jsonl");
    ok(
        d,
        &[
            "convert",
            "-f",
            "mooncake",
            "-i",
            mooncake.to_str().unwrap(),
            "-o",
            "mooncake.parquet",
        ],
    );
    write_synthetic(&d.join("synthetic.parquet"));
    for input in ["mooncake.parquet", "synthetic.parquet"] {
        let mut expand = vec!["kv", "expand", "-i", input, "-o", "expected.parquet"];
        expand.extend(GEOMETRY);
        ok(d, &expand);
        let expected = entries(&d.join("expected.parquet"));
        assert!(!expected.is_empty());
        for router in ["round-robin", "session", "prefix"] {
            for instances in ["1", "4"] {
                let at = format!("{input}, {router}, {instances} instances");
                let mut tiers = vec![
                    "kv",
                    "tiers",
                    "-i",
                    input,
                    "-o",
                    "filtered.parquet",
                    "--router",
                    router,
                    "--instances",
                    instances,
                    "--gpu-capacity-tokens",
                    "0",
                    "--cpu-bytes",
                    "0",
                    "--disk-bytes",
                    "0",
                ];
                tiers.extend(GEOMETRY);
                let stderr = ok(d, &tiers);
                assert!(
                    stderr.contains("local chunks: 0, GPU-skip chunks: 0"),
                    "{at}: {stderr}"
                );
                let filtered: Vec<Request> = RequestReader::open(d.join("filtered.parquet"))
                    .unwrap()
                    .map(Result::unwrap)
                    .collect();
                if instances == "4" && input == "synthetic.parquet" {
                    let used: std::collections::BTreeSet<u32> =
                        filtered.iter().map(|r| r.instance).collect();
                    assert!(used.len() > 1, "{at}: one instance only");
                }
                let mut expand = vec![
                    "kv",
                    "expand",
                    "-i",
                    "filtered.parquet",
                    "-o",
                    "got.parquet",
                ];
                expand.extend(GEOMETRY);
                ok(d, &expand);
                assert_eq!(entries(&d.join("got.parquet")), expected, "{at}");
            }
        }
    }
}

/// The summary names every count the design asks for.
#[test]
fn summary_on_stderr() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write_synthetic(&d.join("in.parquet"));
    let mut args = vec![
        "kv",
        "tiers",
        "-i",
        "in.parquet",
        "-o",
        "out.parquet",
        "--gpu-capacity-tokens",
        "1024",
        "--cpu-bytes",
        "1M",
    ];
    args.extend(GEOMETRY);
    let stderr = ok(d, &args);
    // 1 MiB / (1000 B/token x 256 tokens) = 4 chunks.
    for line in [
        "capacity per instance: GPU 4 chunks, CPU 4 chunks, disk 0 chunks",
        "requests: 60, chunks in: 150, chunks out: ",
        "local chunks: ",
        "GPU-skip chunks: ",
        "requests whose load or store exceeded the CPU tier (A6): 0",
        "Filtered 60 requests → out.parquet",
    ] {
        assert!(stderr.contains(line), "{line}: {stderr}");
    }
}

/// A refusal exits with an error and leaves no output file.
#[test]
fn refusals_leave_no_output() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    write_synthetic(&d.join("in.parquet"));
    for (extra, message) in [
        (&["--gpu-capacity-tokens", "512"][..], "max_chunks (4)"),
        (
            &["--gpu-capacity-tokens", "0", "--state-bytes", "100"],
            "hybrid geometry",
        ),
    ] {
        let mut args = vec!["kv", "tiers", "-i", "in.parquet", "-o", "out.parquet"];
        args.extend(extra);
        args.extend(GEOMETRY);
        let out = cachesim(d, &args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{extra:?}");
        assert!(stderr.contains(message), "{stderr}");
        let names: Vec<_> = std::fs::read_dir(d)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, ["in.parquet"], "{extra:?}");
    }
}
