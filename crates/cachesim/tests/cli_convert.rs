//! Runs the `cachesim` binary's `convert` command.

use std::process::Command;

use cachesim::trace::TraceReader;

#[test]
fn convert_meta_kv_uses_the_meta_importer() {
    let dir = tempfile::tempdir().unwrap();
    let input = dir.path().join("trace.csv");
    let output = dir.path().join("trace.parquet");
    std::fs::write(
        &input,
        "op_time,key,key_size,op,op_count,size,cache_hits,ttl,usecase,sub_usecase\n\
         1,000000000000000a,8,GET,3,5,0,0,1,1\n",
    )
    .unwrap();
    let run = Command::new(env!("CARGO_BIN_EXE_cachesim"))
        .args(["convert", "-f", "meta-kv", "-i"])
        .arg(&input)
        .arg("-o")
        .arg(&output)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let ids: Vec<u64> = TraceReader::open(&output)
        .unwrap()
        .map(|e| e.unwrap().obj_id)
        .collect();
    assert_eq!(ids, [0xa; 3]);
}
