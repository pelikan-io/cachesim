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

/// `convert -f freeinference` on a week's `requests.parquet` with the
/// release's column types, `sessions.parquet` beside it: rows come out in
/// arrival order, chunks are the last block of each full group, and with
/// `--subagent-sessions root` the subagent takes its parent's session.
#[test]
fn convert_freeinference_sorts_and_maps_subagents() {
    use std::sync::Arc;

    use arrow::array::{
        ArrayRef, Int32Array, Int64Array, Int64Builder, LargeListBuilder, StringArray, StructArray,
    };
    use arrow::datatypes::{DataType, Field, Fields};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    fn write(path: &std::path::Path, cols: Vec<(&str, ArrayRef)>) {
        let batch = RecordBatch::try_from_iter(cols).unwrap();
        let file = std::fs::File::create(path).unwrap();
        let mut w = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }

    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    // (session, step, start_ms, block ids), in the release's session order.
    let rows: [(&str, i32, i64, &[i64]); 3] = [
        ("parent", 0, 2_000, &[1, 2, 3]),
        ("parent", 1, 5_000, &[1, 2, 3, 4]),
        ("sub", 0, 3_000, &[7, 8]),
    ];
    let mut blocks = LargeListBuilder::new(Int64Builder::new());
    for r in &rows {
        blocks.values().append_slice(r.3);
        blocks.append(true);
    }
    let names = ["system", "user", "assistant", "tool", "tool_definitions"];
    let fields: Fields = names
        .iter()
        .map(|n| Field::new(*n, DataType::Int64, true))
        .collect();
    let role_cols: Vec<ArrayRef> = names
        .iter()
        .map(|&n| {
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| {
                if n == "user" {
                    16 * r.3.len() as i64 + 5
                } else {
                    0
                }
            }))) as ArrayRef
        })
        .collect();
    write(
        &d.join("requests.parquet"),
        vec![
            (
                "session_id",
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef,
            ),
            (
                "step",
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.1))),
            ),
            (
                "start_ms",
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            ),
            (
                "completion_tokens",
                Arc::new(Int64Array::from(vec![Some(10), None, Some(30)])),
            ),
            (
                "role_tokens",
                Arc::new(StructArray::new(fields, role_cols, None)),
            ),
            ("block_ids", Arc::new(blocks.finish())),
        ],
    );
    write(
        &d.join("sessions.parquet"),
        vec![
            (
                "session_id",
                Arc::new(StringArray::from(vec!["parent", "sub"])) as ArrayRef,
            ),
            (
                "parent_session_id",
                Arc::new(StringArray::from(vec![None, Some("parent")])),
            ),
            (
                "harness",
                Arc::new(StringArray::from(vec!["opencode", "opencode"])),
            ),
        ],
    );
    let (ok, stderr) = run(
        d,
        &[
            "convert",
            "-f",
            "freeinference",
            "-i",
            "requests.parquet",
            "-o",
            "out.parquet",
            "--chunk-tokens",
            "32",
            "--subagent-sessions",
            "root",
        ],
    );
    assert!(ok, "{stderr}");
    assert!(
        stderr.contains("1 subagent sessions (1 requests)"),
        "{stderr}"
    );
    assert!(stderr.contains("chaining violations: 0"), "{stderr}");
    let reader = cachesim::kvtrace::RequestReader::open(d.join("out.parquet")).unwrap();
    assert_eq!(reader.metadata()["kvtrace.converter.subagents"], "root");
    let got: Vec<_> = reader
        .map(|r| {
            let r = r.unwrap();
            (
                r.timestamp,
                r.req_id,
                r.input_tokens,
                r.output_tokens,
                r.chunks,
                r.session_id,
            )
        })
        .collect();
    assert_eq!(
        got,
        [
            (2_000_000_000, 0, 53, 10, vec![0], Some(0)),
            (3_000_000_000, 1, 37, 30, vec![1], Some(0)),
            (5_000_000_000, 2, 69, 0, vec![0, 2], Some(0)),
        ]
    );

    // The option belongs to -f freeinference only.
    let (ok, stderr) = run(
        d,
        &[
            "convert",
            "-f",
            "bailian",
            "-i",
            "requests.parquet",
            "-o",
            "x.parquet",
            "--subagent-sessions",
            "root",
        ],
    );
    assert!(!ok && stderr.contains("--subagent-sessions"), "{stderr}");
}
