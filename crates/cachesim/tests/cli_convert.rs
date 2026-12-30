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

/// `convert -f lmcache-agentic` through the binary: a two-source dataset
/// file, a one-token-per-character tokenizer and a plain template.
#[cfg(feature = "lmcache-agentic")]
#[test]
fn convert_lmcache_agentic_through_the_binary() {
    use std::sync::Arc;

    use arrow::array::{
        Array, ArrayRef, Float64Array, Int64Array, ListArray, StringArray, StructArray,
    };
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType, Field, Fields, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;

    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();

    /// (session_id, messages as (role, content), pre_gap, output_length)
    type Row<'a> = (&'a str, &'a [(&'a str, &'a str)], f64, i64);
    let rows: [Row; 3] = [
        ("swebench__s1", &[("user", "Fix a.py")], 0.0, 3),
        (
            "swebench__s1",
            &[
                ("user", "Fix a.py"),
                ("assistant", "Done."),
                ("user", "Thanks"),
            ],
            0.5,
            4,
        ),
        ("gaia__g1", &[("user", "Why?")], 0.0, 5),
    ];
    let write_dataset = |name: &str, rows: &[Row]| {
        let msgs: Vec<&(&str, &str)> = rows.iter().flat_map(|r| r.1.iter()).collect();
        let fields = Fields::from(vec![
            Field::new("role", DataType::Utf8, true),
            Field::new("content", DataType::Utf8, true),
        ]);
        let message = StructArray::new(
            fields.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(msgs.iter().map(|m| m.0))) as ArrayRef,
                Arc::new(StringArray::from_iter_values(msgs.iter().map(|m| m.1))),
            ],
            None,
        );
        let input = ListArray::new(
            Arc::new(Field::new("element", DataType::Struct(fields), true)),
            OffsetBuffer::from_lengths(rows.iter().map(|r| r.1.len())),
            Arc::new(message),
            None,
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("session_id", DataType::Utf8, true),
            Field::new("input", input.data_type().clone(), true),
            Field::new("output_length", DataType::Int64, true),
            Field::new("pre_gap", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(input),
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
                Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))),
            ],
        )
        .unwrap();
        let mut w =
            ArrowWriter::try_new(std::fs::File::create(d.join(name)).unwrap(), schema, None)
                .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    };
    write_dataset("data.parquet", &rows);

    // A legacy tokenizer.json: one token per printable ASCII character.
    let vocab: Vec<String> = std::iter::once('\n')
        .chain(' '..='~')
        .enumerate()
        .map(|(i, c)| {
            let key = match c {
                '\n' => "\\n".to_string(),
                '"' => "\\\"".to_string(),
                '\\' => "\\\\".to_string(),
                c => c.to_string(),
            };
            format!("\"{key}\": {i}")
        })
        .collect();
    std::fs::write(
        d.join("tokenizer.json"),
        format!(
            "{{\"version\": \"1.0\", \"truncation\": null, \"padding\": null, \
             \"added_tokens\": [], \"normalizer\": null, \"pre_tokenizer\": null, \
             \"post_processor\": null, \"decoder\": null, \"model\": {{\"type\": \"BPE\", \
             \"dropout\": null, \"unk_token\": null, \"continuing_subword_prefix\": null, \
             \"end_of_word_suffix\": null, \"fuse_unk\": false, \"byte_fallback\": false, \
             \"ignore_merges\": false, \"vocab\": {{{}}}, \"merges\": []}}}}",
            vocab.join(", ")
        ),
    )
    .unwrap();
    std::fs::write(
        d.join("chat.jinja"),
        "{% for m in messages %}<{{ m.role }}>{{ m.content }}\n{% endfor %}\
         {% if add_generation_prompt %}<assistant>{% endif %}",
    )
    .unwrap();

    let (ok, stderr) = run(
        d,
        &[
            "convert",
            "-f",
            "lmcache-agentic",
            "-i",
            "data.parquet",
            "-o",
            "out.parquet",
            "--chunk-tokens",
            "4",
            "--source",
            "swebench",
            "--tokenizer",
            "tokenizer.json",
            "--tokenizer-name",
            "test/chars",
            "--tokenizer-revision",
            "r1",
            "--chat-template",
            "chat.jinja",
            "--dataset-revision",
            "test-rev",
        ],
    );
    assert!(ok, "{stderr}");
    assert!(stderr.contains("read 3 rows"), "{stderr}");
    assert!(stderr.contains("1 requests checked"), "{stderr}");

    let reader = cachesim::kvtrace::RequestReader::open(d.join("out.parquet")).unwrap();
    let meta = reader.metadata().clone();
    let reqs: Vec<_> = reader.map(|r| r.unwrap()).collect();
    let first = "<user>Fix a.py\n<assistant>";
    let second = "<user>Fix a.py\n<assistant>Done.\n<user>Thanks\n<assistant>";
    assert_eq!(
        reqs.iter()
            .map(|r| (r.timestamp, r.session_id, r.input_tokens, r.output_tokens))
            .collect::<Vec<_>>(),
        [
            (0, Some(0), first.len() as u32, 3),
            (500_000_000, Some(0), second.len() as u32, 4)
        ]
    );
    // 26 and 56 tokens: 6 and 14 full chunks of 4, the first 6 shared.
    assert_eq!(reqs[0].chunks, (0..6).collect::<Vec<u64>>());
    assert_eq!(reqs[1].chunks, (0..14).collect::<Vec<u64>>());
    for (k, v) in [
        ("kvtrace.source.format", "lmcache-agentic"),
        ("kvtrace.source.revision", "test-rev"),
        ("kvtrace.converter.tokenizer", "test/chars"),
        ("kvtrace.converter.chat_template", "test/chars"),
        ("kvtrace.converter.chat_template_revision", "r1"),
        ("kvtrace.converter.sources_written", "swebench"),
        ("kvtrace.converter.source_rows_read", "gaia=1,swebench=2"),
        ("kvtrace.converter.response_not_in_input", "0"),
        ("kvtrace.chunk_tokens", "4"),
    ] {
        assert_eq!(meta.get(k).map(String::as_str), Some(v), "{k}");
    }

    // A second request without the previous response: the count is
    // printed (and recorded) whatever the chunks.
    write_dataset(
        "missing.parquet",
        &[
            ("swebench__s2", &[("user", "Fix a.py")], 0.0, 3),
            (
                "swebench__s2",
                &[("user", "Fix a.py"), ("user", "Missing a parameter.")],
                0.5,
                4,
            ),
        ],
    );
    let (ok, stderr) = run(
        d,
        &[
            "convert",
            "-f",
            "lmcache-agentic",
            "-i",
            "missing.parquet",
            "-o",
            "missing-out.parquet",
            "--chunk-tokens",
            "4096",
            "--tokenizer",
            "tokenizer.json",
            "--tokenizer-name",
            "test/chars",
            "--tokenizer-revision",
            "r1",
            "--chat-template",
            "chat.jinja",
            "--dataset-revision",
            "test-rev",
        ],
    );
    assert!(ok, "{stderr}");
    assert!(
        stderr.contains("0 response not in input (data)")
            && stderr.contains("1 without the previous response"),
        "{stderr}"
    );
    let meta = cachesim::kvtrace::RequestReader::open(d.join("missing-out.parquet"))
        .unwrap()
        .metadata()
        .clone();
    assert_eq!(meta["kvtrace.converter.response_not_in_input"], "1");

    // A source with no row is an error, and writes nothing: no output and
    // no temporary file.
    let listing = || {
        let mut names: Vec<_> = std::fs::read_dir(d)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        names.sort();
        names
    };
    let before = listing();
    let (ok, stderr) = run(
        d,
        &[
            "convert",
            "-f",
            "lmcache-agentic",
            "-i",
            "data.parquet",
            "-o",
            "none.parquet",
            "--source",
            "wildclaw",
            "--tokenizer",
            "tokenizer.json",
            "--tokenizer-name",
            "test/chars",
            "--tokenizer-revision",
            "r1",
            "--chat-template",
            "chat.jinja",
            "--dataset-revision",
            "test-rev",
        ],
    );
    assert!(!ok);
    assert!(
        stderr.contains("no row is from source wildclaw"),
        "{stderr}"
    );
    assert!(!d.join("none.parquet").exists());
    assert_eq!(listing(), before);
}

/// The bytes of an lcp file (PrefixSim doc/lcp_format.md) holding
/// `(start_time_us, input_length, first block id)` requests, each with
/// ceil(input_length / 16) consecutive block ids.
fn lcp_file(recs: &[(i64, i32, u64)]) -> Vec<u8> {
    const MAGIC: u64 = 0x6c63_7000_0000_0001;
    let mut b = vec![0u8; 8192];
    let n_block: u64 = recs.iter().map(|r| (r.1 as u64).div_ceil(16)).sum();
    for (off, v) in [
        (0, MAGIC),
        (8, 1),
        (16, 1),
        (24, recs.len() as u64),
        (32, n_block),
        (88, 16),
        (8184, MAGIC),
    ] {
        b[off..off + 8].copy_from_slice(&v.to_le_bytes());
    }
    for (i, &(start, input, first)) in recs.iter().enumerate() {
        let n = (input as u64).div_ceil(16);
        b.extend_from_slice(&start.to_le_bytes());
        b.extend_from_slice(&(100 + i as i64).to_le_bytes()); // complete_time_us
        b.extend_from_slice(&[0u8; 24]); // chat_id, parent_chat_id, session_next_req
        b.extend_from_slice(&(i as u32 + 1).to_le_bytes()); // session_id
        b.extend_from_slice(&0u32.to_le_bytes()); // user_id
        b.extend_from_slice(&(n as u32).to_le_bytes());
        b.extend_from_slice(&input.to_le_bytes());
        b.extend_from_slice(&(-1i32).to_le_bytes()); // output_length
        b.extend_from_slice(&[0u8; 8]); // turn, type_id
        for id in first..first + n {
            b.extend_from_slice(&id.to_le_bytes());
            b.extend_from_slice(&0i64.to_le_bytes());
        }
    }
    b
}

/// `convert -f lcp` sorts into arrival order, removes the time origin, adds
/// the epoch and applies the window.
#[test]
fn convert_lcp_sorts_and_windows() {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    let base = 14_701_072_601_984;
    std::fs::write(
        d.join("t.lcp"),
        lcp_file(&[
            (base + 2_000_000, 512, 1),
            (base, 250, 33),
            (base + 86_400_000_000, 256, 49),
        ]),
    )
    .unwrap();
    let (ok, err) = run(
        d,
        &[
            "convert",
            "-f",
            "lcp",
            "-i",
            "t.lcp",
            "-o",
            "out.parquet",
            "--epoch-ns",
            "1000",
        ],
    );
    assert!(ok, "{err}");
    assert!(err.contains("read 3 requests (header n_req 3)"), "{err}");
    let rows: Vec<_> = cachesim::kvtrace::RequestReader::open(d.join("out.parquet"))
        .unwrap()
        .map(|r| r.unwrap())
        .map(|r| {
            (
                r.timestamp,
                r.req_id,
                r.chunks,
                r.session_id,
                r.output_tokens,
            )
        })
        .collect();
    assert_eq!(
        rows,
        vec![
            (1000, 0, vec![], Some(2), 0),
            (2_000_001_000, 1, vec![16, 32], Some(1), 0),
            (86_400_000_001_000, 2, vec![64], Some(3), 0),
        ]
    );

    let (ok, err) = run(
        d,
        &[
            "convert",
            "-f",
            "lcp",
            "-i",
            "t.lcp",
            "-o",
            "win.parquet",
            "--window-start",
            "1s",
            "--window-end",
            "1d",
        ],
    );
    assert!(ok, "{err}");
    assert!(err.contains("1 requests before it, 1 after it"), "{err}");
    let rows: Vec<_> = cachesim::kvtrace::RequestReader::open(d.join("win.parquet"))
        .unwrap()
        .map(|r| r.unwrap())
        .map(|r| (r.timestamp, r.req_id))
        .collect();
    assert_eq!(rows, vec![(2_000_000_000, 0)]);
}
