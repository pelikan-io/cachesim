//! Fill in `next_access_vtime` for a trace that lacks it.
//!
//! The oracle policies read `next_access_vtime` as the virtual time (row
//! index) of the object's next request, or `-1` when there is none. A trace
//! converted from CSV has `-1` in every row, so the oracle has no
//! information to rank objects by. [`annotate_next_access`] computes the
//! column from the request sequence.
//!
//! The computation needs the future, so it takes two passes:
//!
//! 1. Backward pass. Walk the row groups last to first, reading only the
//!    `obj_id` column, and keep a map from object id to the virtual time of
//!    its earliest request seen so far. That is the next request for the row
//!    being visited. Each row's answer is written to a temporary file at the
//!    row's offset. Memory is one row group of ids plus the map, which has an
//!    entry per distinct object.
//! 2. Forward pass. Stream the input, replace `next_access_vtime` in each row
//!    with the answer from the temporary file, and write the output. Every
//!    other column and the file's key-value metadata are copied unchanged.
//!
//! Memory use does not grow with the number of rows beyond the object map.

use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;

use arrow::array::{Array, UInt64Array};
use kvtrace::output::plan_output;
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ProjectionMask;

use crate::trace::{trace_schema, TraceReader, TraceWriter};
use crate::Error;

/// What an annotation pass found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AnnotateStats {
    /// Rows in the trace.
    pub rows: u64,
    /// Distinct `obj_id` values.
    pub unique_objects: u64,
    /// Rows whose object is requested again later (`next_access_vtime >= 0`).
    pub reused_rows: u64,
}

/// Rewrite `input` to `output` with `next_access_vtime` computed from the
/// request sequence. Every other column (`key_size` and `value_size`
/// included) and the key-value metadata are copied unchanged.
///
/// Virtual time is the zero-based row index. A row's `next_access_vtime` is
/// the index of the next row with the same `obj_id`, or `-1` if there is
/// none.
///
/// The output is written as described on [`plan_output`]: `output` may not be
/// the input file, and the result is written to a temporary file that
/// replaces `output` only on success, so a failed run leaves an existing
/// `output` unchanged.
pub fn annotate_next_access(
    input: impl AsRef<Path>,
    output: impl AsRef<Path>,
    batch_size: usize,
) -> Result<AnnotateStats, Error> {
    let input = input.as_ref();
    let out = plan_output(input, &std::fs::metadata(input)?, output.as_ref())?;
    // The answers file is 8 bytes per row. Put it beside the output when the
    // output is written through a temporary file, so that a small or
    // memory-backed system temp directory is not filled.
    let scratch_dir = out.temp.as_ref().and_then(|t| t.parent()).map(|d| {
        if d.as_os_str().is_empty() {
            Path::new(".")
        } else {
            d
        }
    });
    let result = annotate_to(
        input,
        out.target(),
        batch_size,
        out.temp.is_some(),
        scratch_dir,
    )
    .and_then(|stats| out.commit().map(|()| stats).map_err(Error::from));
    if result.is_err() {
        out.discard();
    }
    result
}

/// `TraceWriter` writes the columns of `trace_schema()` only, so a column
/// outside it would be dropped. Refuse the file and name the column.
fn check_columns(schema: &arrow::datatypes::Schema) -> Result<(), Error> {
    let known = trace_schema();
    for f in schema.fields() {
        if known.field_with_name(f.name()).is_err() {
            return Err(Error::InvalidFormat(format!(
                "column `{}` is not part of the trace schema and annotate cannot copy it",
                f.name()
            )));
        }
    }
    Ok(())
}

fn annotate_to(
    input: &Path,
    target: &Path,
    batch_size: usize,
    sync: bool,
    scratch_dir: Option<&Path>,
) -> Result<AnnotateStats, Error> {
    // Opened first: it checks the column types before the backward pass.
    let reader = TraceReader::open(input)?;
    // Row-group geometry from the footer: how many groups, how long each is,
    // and where each starts in virtual time.
    // The metadata is loaded once here and reused for every row group.
    let reader_meta = ArrowReaderMetadata::load(&File::open(input)?, Default::default())?;
    check_columns(reader_meta.schema())?;
    let builder =
        ParquetRecordBatchReaderBuilder::new_with_metadata(File::open(input)?, reader_meta.clone());
    let meta = builder.metadata().clone();
    let group_rows: Vec<usize> = (0..meta.num_row_groups())
        .map(|k| meta.row_group(k).num_rows() as usize)
        .collect();
    let mut bases = Vec::with_capacity(group_rows.len());
    let mut acc = 0usize;
    for &n in &group_rows {
        bases.push(acc);
        acc += n;
    }
    let total_rows = acc;

    let obj_id_leaf = builder
        .parquet_schema()
        .columns()
        .iter()
        .position(|c| c.name() == "obj_id")
        .ok_or_else(|| Error::InvalidFormat("trace has no obj_id column".into()))?;
    let mask = ProjectionMask::leaves(builder.parquet_schema(), [obj_id_leaf]);
    drop(builder);

    // Backward pass: answers go to a temporary file at their row offset.
    let mut answers_file = match scratch_dir {
        Some(dir) => tempfile::tempfile_in(dir)?,
        None => tempfile::tempfile()?,
    };
    let mut next_seen: HashMap<u64, i64> = HashMap::new();
    let mut reused_rows = 0u64;
    let mut ids: Vec<u64> = Vec::new();
    let mut answers: Vec<u8> = Vec::new();

    for k in (0..group_rows.len()).rev() {
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            File::open(input)?,
            reader_meta.clone(),
        )
        .with_row_groups(vec![k])
        .with_projection(mask.clone())
        .with_batch_size(batch_size.max(1))
        .build()?;

        ids.clear();
        ids.reserve(group_rows[k]);
        for batch in reader {
            let batch = batch?;
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| Error::InvalidFormat("obj_id column is not UInt64".into()))?;
            if col.null_count() != 0 {
                return Err(Error::InvalidFormat("obj_id column has nulls".into()));
            }
            ids.extend_from_slice(col.values());
        }
        if ids.len() != group_rows[k] {
            return Err(Error::InvalidFormat(format!(
                "row group {k}: footer says {} rows, read {}",
                group_rows[k],
                ids.len()
            )));
        }

        answers.clear();
        answers.resize(ids.len() * 8, 0);
        for (i, &id) in ids.iter().enumerate().rev() {
            let vtime = (bases[k] + i) as i64;
            let next = next_seen.insert(id, vtime).unwrap_or(-1);
            if next >= 0 {
                reused_rows += 1;
            }
            answers[i * 8..i * 8 + 8].copy_from_slice(&next.to_le_bytes());
        }
        answers_file.seek(SeekFrom::Start((bases[k] * 8) as u64))?;
        answers_file.write_all(&answers)?;
    }
    let unique_objects = next_seen.len() as u64;
    drop(next_seen);

    // Forward pass: copy each row with its answer.
    answers_file.seek(SeekFrom::Start(0))?;
    let mut answers_in = BufReader::new(answers_file);
    let mut writer = TraceWriter::create(target, batch_size)?;
    for (k, v) in reader.key_value_metadata() {
        writer.append_key_value_metadata(k.clone(), v.clone());
    }
    let mut buf = [0u8; 8];
    let mut rows = 0u64;
    for entry in reader {
        let mut entry = entry?;
        answers_in.read_exact(&mut buf)?;
        entry.next_access_vtime = i64::from_le_bytes(buf);
        writer.write(&entry)?;
        rows += 1;
    }
    if rows as usize != total_rows {
        return Err(Error::InvalidFormat(format!(
            "footer says {total_rows} rows, read {rows}"
        )));
    }
    if sync {
        writer.finish_synced()?;
    } else {
        writer.finish()?;
    }

    Ok(AnnotateStats {
        rows,
        unique_objects,
        reused_rows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace::{trace_schema, TraceEntry};
    use arrow::array::{Int32Array, Int64Array, TimestampNanosecondArray, UInt32Array, UInt8Array};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    /// The answer computed the obvious way: for each row, scan forward.
    fn naive(ids: &[u64]) -> Vec<i64> {
        ids.iter()
            .enumerate()
            .map(|(i, &id)| {
                ids[i + 1..]
                    .iter()
                    .position(|&j| j == id)
                    .map(|p| (i + 1 + p) as i64)
                    .unwrap_or(-1)
            })
            .collect()
    }

    /// Write `ids` as a trace with `row_group` rows per row group, every
    /// `next_access_vtime` at -1 (as a CSV conversion leaves it), and one
    /// key-value metadata pair.
    fn write_unannotated(path: &Path, ids: &[u64], row_group: usize) {
        let n = ids.len();
        let schema = Arc::new(trace_schema());
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(row_group))
            .set_key_value_metadata(Some(vec![KeyValue::new(
                "test.key".to_string(),
                "test value".to_string(),
            )]))
            .build();
        let mut w =
            ArrowWriter::try_new(File::create(path).unwrap(), schema.clone(), Some(props)).unwrap();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(
                    TimestampNanosecondArray::from(
                        (0..n as i64).map(|i| i * 7).collect::<Vec<_>>(),
                    )
                    .with_timezone("UTC"),
                ),
                Arc::new(UInt64Array::from(ids.to_vec())),
                Arc::new(UInt32Array::from(
                    (0..n as u32).map(|i| i + 1).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(vec![-1i64; n])),
                Arc::new(UInt8Array::from(
                    (0..n)
                        .map(|i| (i % 3 != 0).then_some(3u8))
                        .collect::<Vec<_>>(),
                )),
                Arc::new(Int32Array::from(vec![Some(60i32); n])),
                // key_size 1 and value_size i on even rows, so obj_size i + 1
                // keeps the size rule; odd rows have no value_size.
                Arc::new(UInt32Array::from(vec![Some(1u32); n])),
                Arc::new(UInt32Array::from(
                    (0..n as u32)
                        .map(|i| (i % 2 == 0).then_some(i))
                        .collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }

    fn read_all(path: &Path) -> Vec<TraceEntry> {
        TraceReader::open(path)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap()
    }

    fn pseudo_random_ids(n: usize, space: u64) -> Vec<u64> {
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        (0..n)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x % space
            })
            .collect()
    }

    #[test]
    fn matches_naive_across_row_groups() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.parquet");
        let output = dir.path().join("out.parquet");

        // 5000 rows over 300 ids in row groups of 100: most reuse crosses a
        // row-group boundary.
        let ids = pseudo_random_ids(5_000, 300);
        write_unannotated(&input, &ids, 100);
        let groups = ParquetRecordBatchReaderBuilder::try_new(File::open(&input).unwrap())
            .unwrap()
            .metadata()
            .num_row_groups();
        assert_eq!(groups, 50);

        let stats = annotate_next_access(&input, &output, 64).unwrap();
        let expected = naive(&ids);
        let got = read_all(&output);
        assert_eq!(got.len(), ids.len());
        let cross = got
            .iter()
            .enumerate()
            .filter(|(i, e)| {
                e.next_access_vtime >= 0 && *i / 100 != e.next_access_vtime as usize / 100
            })
            .count();
        assert!(cross > 1000, "only {cross} cross-group links");
        for (i, e) in got.iter().enumerate() {
            assert_eq!(e.next_access_vtime, expected[i], "row {i}");
        }

        assert_eq!(stats.rows, ids.len() as u64);
        assert_eq!(
            stats.unique_objects,
            ids.iter().collect::<std::collections::HashSet<_>>().len() as u64
        );
        assert_eq!(
            stats.reused_rows,
            expected.iter().filter(|&&v| v >= 0).count() as u64
        );
    }

    #[test]
    fn single_access_objects_get_minus_one() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.parquet");
        let output = dir.path().join("out.parquet");
        write_unannotated(&input, &[1, 2, 3, 2, 1], 2);

        let stats = annotate_next_access(&input, &output, 64).unwrap();
        let got: Vec<i64> = read_all(&output)
            .iter()
            .map(|e| e.next_access_vtime)
            .collect();
        assert_eq!(got, vec![4, 3, -1, -1, -1]);
        assert_eq!(stats.reused_rows, 2);
        assert_eq!(stats.unique_objects, 3);
    }

    #[test]
    fn other_columns_and_metadata_are_copied() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.parquet");
        let output = dir.path().join("out.parquet");
        let ids = pseudo_random_ids(500, 40);
        write_unannotated(&input, &ids, 70);

        annotate_next_access(&input, &output, 64).unwrap();
        let before = read_all(&input);
        let after = read_all(&output);
        assert_eq!(before.len(), after.len());
        for (i, (b, a)) in before.iter().zip(&after).enumerate() {
            assert_eq!(a.timestamp, i as i64 * 7);
            assert_eq!(a.timestamp, b.timestamp);
            assert_eq!(a.obj_id, b.obj_id);
            assert_eq!(a.obj_size, b.obj_size);
            assert_eq!(a.obj_size, i as u32 + 1);
            assert_eq!(a.op, b.op);
            assert_eq!(a.op, (i % 3 != 0).then_some(3));
            assert_eq!(a.ttl, Some(60));
            assert_eq!(a.key_size, Some(1));
            assert_eq!(a.key_size, b.key_size);
            assert_eq!(a.value_size, (i % 2 == 0).then_some(i as u32));
            assert_eq!(a.value_size, b.value_size);
        }
        let meta = TraceReader::open(&output).unwrap();
        assert_eq!(
            meta.key_value_metadata()
                .get("test.key")
                .map(String::as_str),
            Some("test value")
        );
    }

    #[test]
    fn output_equal_to_input_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.parquet");
        write_unannotated(&input, &[1, 2, 1], 2);
        let before = std::fs::read(&input).unwrap();

        let err = annotate_next_access(&input, &input, 64).unwrap_err();
        assert!(matches!(err, Error::InvalidFormat(_)), "{err:?}");
        assert_eq!(std::fs::read(&input).unwrap(), before);
        // No temporary file is left beside it.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn failed_run_leaves_existing_output_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.parquet");
        let output = dir.path().join("out.parquet");
        write_unannotated(&input, &[1, 2, 1], 2);
        std::fs::write(&output, b"existing output").unwrap();

        // Corrupt the input past the point where it can be opened: a footer
        // that parses but whose row groups cannot be decoded.
        let mut bytes = std::fs::read(&input).unwrap();
        for b in &mut bytes[4..40] {
            *b ^= 0xFF;
        }
        std::fs::write(&input, &bytes).unwrap();

        assert!(annotate_next_access(&input, &output, 64).is_err());
        assert_eq!(std::fs::read(&output).unwrap(), b"existing output");
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names.len(), 2, "leftover files: {names:?}");
    }

    #[test]
    fn missing_input_leaves_existing_output_unchanged() {
        let dir = tempfile::tempdir().unwrap();
        let output = dir.path().join("out.parquet");
        std::fs::write(&output, b"existing output").unwrap();
        assert!(annotate_next_access(dir.path().join("none.parquet"), &output, 64).is_err());
        assert_eq!(std::fs::read(&output).unwrap(), b"existing output");
    }

    #[test]
    fn extra_column_is_refused_and_named() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.parquet");
        let output = dir.path().join("out.parquet");
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new("obj_id", arrow::datatypes::DataType::UInt64, false),
            arrow::datatypes::Field::new("obj_size", arrow::datatypes::DataType::UInt32, false),
            arrow::datatypes::Field::new(
                "timestamp",
                arrow::datatypes::DataType::Timestamp(
                    arrow::datatypes::TimeUnit::Nanosecond,
                    Some("UTC".into()),
                ),
                false,
            ),
            arrow::datatypes::Field::new("key_blob", arrow::datatypes::DataType::UInt32, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![1, 1])),
                Arc::new(UInt32Array::from(vec![5, 5])),
                Arc::new(TimestampNanosecondArray::from(vec![1i64, 2]).with_timezone("UTC")),
                Arc::new(UInt32Array::from(vec![0, 0])),
            ],
        )
        .unwrap();
        let mut w = ArrowWriter::try_new(File::create(&input).unwrap(), schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();

        // The reader ignores the extra column.
        assert_eq!(TraceReader::open(&input).unwrap().count(), 2);
        let err = annotate_next_access(&input, &output, 64).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidFormat(m) if m.contains("key_blob")),
            "{err:?}"
        );
        assert!(!output.exists());
    }

    #[test]
    fn wrong_typed_column_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("in.parquet");
        let output = dir.path().join("out.parquet");
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![
            arrow::datatypes::Field::new(
                "timestamp",
                arrow::datatypes::DataType::Timestamp(
                    arrow::datatypes::TimeUnit::Nanosecond,
                    Some("UTC".into()),
                ),
                false,
            ),
            arrow::datatypes::Field::new("obj_id", arrow::datatypes::DataType::UInt64, false),
            arrow::datatypes::Field::new("obj_size", arrow::datatypes::DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(TimestampNanosecondArray::from(vec![1i64, 2]).with_timezone("UTC")),
                Arc::new(UInt64Array::from(vec![1, 1])),
                Arc::new(Int64Array::from(vec![5, 5])),
            ],
        )
        .unwrap();
        let mut w = ArrowWriter::try_new(File::create(&input).unwrap(), schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let err = annotate_next_access(&input, &output, 64).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidFormat(m) if m.contains("obj_size")),
            "{err:?}"
        );
        assert!(!output.exists());
    }
}
