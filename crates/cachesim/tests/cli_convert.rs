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
