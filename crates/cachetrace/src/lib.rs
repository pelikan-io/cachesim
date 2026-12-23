//! Object-level cache trace format.
//!
//! One row is one cache request. The on-disk format is Parquet, with a schema
//! compatible with libCacheSim's `oracleGeneral` binary trace format:
//!
//! | Field              | Type   | Bytes | Description                        |
//! |--------------------|--------|-------|------------------------------------|
//! | timestamp          | i64    | 8     | Timestamp(ns, UTC) since epoch     |
//! | obj_id             | u64    | 8     | Object identifier                  |
//! | obj_size           | u32    | 4     | Object size in bytes               |
//! | next_access_vtime  | i64    | 8     | Virtual time of next access        |
//!
//! Optional extension columns: `op` and `ttl` support the richer
//! `oracleGeneralOpNs` format and workloads with mixed operations;
//! `key_size` and `value_size` hold the key and value lengths when the source
//! records them. See [`TraceEntry`] for what the size fields mean and the rule
//! that relates them.
//!
//! The core of the crate is the schema ([`trace_schema`]), the row type
//! ([`TraceEntry`], [`Op`]), [`TraceReader`] and [`TraceWriter`]. The `import`
//! cargo feature (on by default) adds conversion from libCacheSim binary
//! traces, [pelikan-io/cache-trace](https://github.com/pelikan-io/cache-trace)
//! CSV files and Meta's key-value cache trace CSV files (both optionally
//! zstd-compressed). Build with
//! `default-features = false` to leave the importers out; that removes this
//! crate's direct dependencies on `ahash` and `zstd`, but both are still
//! built through `arrow` and `parquet`.

use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, Int32Array, Int64Array, TimestampNanosecondArray, UInt32Array, UInt64Array,
    UInt8Array,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

#[cfg(feature = "import")]
mod import;
#[cfg(feature = "import")]
pub use import::{
    convert_bin_to_parquet, convert_cache_trace_to_parquet, convert_meta_kv_to_parquet, BinFormat,
};

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Error type for trace I/O and conversion.
///
/// Non-exhaustive so that a variant can be added without breaking callers
/// that match on it.
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    #[error("Invalid format: {0}")]
    InvalidFormat(String),
}

// ---------------------------------------------------------------------------
// Operation types (compatible with libCacheSim req_op_e)
// ---------------------------------------------------------------------------

/// Cache operation type, matching libCacheSim's `req_op_e` enum values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Op {
    Nop = 0,
    Get = 1,
    Gets = 2,
    Set = 3,
    Add = 4,
    Cas = 5,
    Replace = 6,
    Append = 7,
    Prepend = 8,
    Delete = 9,
    Incr = 10,
    Decr = 11,
    Read = 12,
    Write = 13,
    Update = 14,
    Invalid = 15,
}

impl Op {
    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Nop,
            1 => Self::Get,
            2 => Self::Gets,
            3 => Self::Set,
            4 => Self::Add,
            5 => Self::Cas,
            6 => Self::Replace,
            7 => Self::Append,
            8 => Self::Prepend,
            9 => Self::Delete,
            10 => Self::Incr,
            11 => Self::Decr,
            12 => Self::Read,
            13 => Self::Write,
            14 => Self::Update,
            _ => Self::Invalid,
        }
    }

    /// Returns `true` for operations that are logically reads / lookups.
    pub fn is_read(self) -> bool {
        matches!(self, Self::Get | Self::Gets | Self::Read | Self::Nop)
    }

    /// Returns `true` for operations that are logically writes / stores.
    pub fn is_write(self) -> bool {
        matches!(
            self,
            Self::Set
                | Self::Add
                | Self::Cas
                | Self::Replace
                | Self::Append
                | Self::Prepend
                | Self::Write
                | Self::Update
                | Self::Incr
                | Self::Decr
        )
    }

    /// Returns `true` for delete operations.
    pub fn is_delete(self) -> bool {
        matches!(self, Self::Delete)
    }
}

// ---------------------------------------------------------------------------
// Trace entry
// ---------------------------------------------------------------------------

/// A single trace request, field-compatible with libCacheSim's oracleGeneral.
///
/// Non-exhaustive so that a column can be added without breaking callers:
/// build one with [`TraceEntry::new`] and assign the other fields.
///
/// # Sizes
///
/// `obj_size` is the object's size as the source defines it. The CSV
/// importers write key + value. A libCacheSim binary trace keeps its own
/// meaning: the published Twitter files hold key + value, and the published
/// Meta key-value files hold the value alone. `kv expand` writes the
/// object's bytes, with no key.
///
/// `key_size` and `value_size` are lengths in bytes. `None` means unknown;
/// `Some(0)` means a length of zero. Either may be `None` without the other.
/// The size rule, checked by [`TraceWriter::write`] and by [`TraceReader`]
/// for every row (see [`TraceEntry::check_sizes`]):
///
/// - when both are set, `key_size + value_size` (as u64) equals `obj_size`;
/// - when one is set, it is not larger than `obj_size`.
///
/// Do not compute a missing part by subtracting the other from `obj_size`,
/// because `obj_size` may not include the key. A consumer that finds
/// `value_size` null may use `obj_size` as an approximation of the value
/// length, and should say that it does.
///
/// What writes the two fields:
///
/// - The cache-trace CSV importer: `key_size` as recorded; `value_size` as
///   recorded when not 0, and for a 0, `Some(0)` on `set`, `add`, `replace`,
///   `cas`, `append` and `prepend` and `None` on every other op, because
///   the source records 0 for a miss.
/// - The Meta key-value CSV importer: `key_size` as recorded; `value_size`
///   recorded, or filled from another row of the key as `obj_size` is, and
///   `None` for a key that never has a size.
/// - Both CSV importers fail when key + value is larger than `u32::MAX`.
/// - The libCacheSim binary importers and `cachesim gen`: `None` for both.
/// - `cachesim kv expand`: `key_size` `None`, `value_size` = `obj_size`.
/// - `cachesim annotate`: copied from the input.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct TraceEntry {
    /// Real time as nanoseconds since Unix epoch (stored as Arrow
    /// `Timestamp(Nanosecond, Some("UTC"))` in Parquet).
    pub timestamp: i64,
    /// Object identifier.
    pub obj_id: u64,
    /// Object size in bytes, as the source defines it (see
    /// [Sizes](#sizes)).
    pub obj_size: u32,
    /// Virtual time of the next access to this object.
    /// `-1` (or `i64::MAX`) means there is no future access.
    pub next_access_vtime: i64,
    /// Operation type (extended field, absent in basic oracleGeneral).
    pub op: Option<u8>,
    /// Time-to-live in seconds (extended field).
    pub ttl: Option<i32>,
    /// Key length in bytes; `None` when unknown (see [Sizes](#sizes)).
    pub key_size: Option<u32>,
    /// Value length in bytes; `None` when unknown (see [Sizes](#sizes)).
    pub value_size: Option<u32>,
}

impl TraceEntry {
    /// An entry with the three required fields, `next_access_vtime` -1 (no
    /// known reuse) and every optional field `None`.
    pub fn new(timestamp: i64, obj_id: u64, obj_size: u32) -> Self {
        Self {
            timestamp,
            obj_id,
            obj_size,
            next_access_vtime: -1,
            op: None,
            ttl: None,
            key_size: None,
            value_size: None,
        }
    }

    /// Check the size rule (see [Sizes](#sizes)): when `key_size` and
    /// `value_size` are both set their sum (as u64) equals `obj_size`, and
    /// when one is set it is not larger than `obj_size`. A row that breaks it
    /// is [`Error::InvalidFormat`] naming its `obj_id` and the three sizes.
    pub fn check_sizes(&self) -> Result<(), Error> {
        let obj = u64::from(self.obj_size);
        let ok = match (self.key_size, self.value_size) {
            (Some(k), Some(v)) => u64::from(k) + u64::from(v) == obj,
            (Some(x), None) | (None, Some(x)) => u64::from(x) <= obj,
            (None, None) => true,
        };
        if ok {
            return Ok(());
        }
        let show = |v: Option<u32>| v.map_or_else(|| "null".to_string(), |v| v.to_string());
        Err(Error::InvalidFormat(format!(
            "row with obj_id {} breaks the size rule: key_size {}, value_size {}, obj_size {} \
             (key_size + value_size must equal obj_size when both are set, and either alone \
             must not exceed it)",
            self.obj_id,
            show(self.key_size),
            show(self.value_size),
            self.obj_size
        )))
    }
}

// ---------------------------------------------------------------------------
// Parquet schema
// ---------------------------------------------------------------------------

/// Canonical Arrow schema for cachesim trace files.
pub fn trace_schema() -> Schema {
    Schema::new(vec![
        Field::new(
            "timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC"))),
            false,
        ),
        Field::new("obj_id", DataType::UInt64, false),
        Field::new("obj_size", DataType::UInt32, false),
        Field::new("next_access_vtime", DataType::Int64, false),
        Field::new("op", DataType::UInt8, true),
        Field::new("ttl", DataType::Int32, true),
        Field::new("key_size", DataType::UInt32, true),
        Field::new("value_size", DataType::UInt32, true),
    ])
}

// ---------------------------------------------------------------------------
// Parquet reader
// ---------------------------------------------------------------------------

/// Rows decoded per record batch. Large enough that per-batch overhead is
/// negligible against a multi-billion-row trace, small enough (a few MiB for
/// this schema) that the working set stays in cache.
const READ_BATCH_SIZE: usize = 65_536;

/// Key the Arrow writer stores the serialized schema under.
const ARROW_SCHEMA_KEY: &str = "ARROW:schema";

/// Reads trace entries from a Parquet file, one record batch at a time.
///
/// The file is never loaded whole: only the current batch is resident, so a
/// trace larger than memory streams through at a fixed footprint. The total
/// row count comes from the Parquet footer and is available before the first
/// row is decoded.
pub struct TraceReader {
    batches: ParquetRecordBatchReader,
    total_entries: usize,
    metadata: BTreeMap<String, String>,
    current: Option<Columns>,
    row_idx: usize,
    /// Set once a batch fails to decode or a row breaks the size rule; the
    /// iterator is exhausted afterwards rather than skipping to the next row group and silently dropping rows.
    failed: bool,
}

/// The current batch, downcast once so each row is a plain array index rather
/// than a name lookup plus a dynamic downcast.
struct Columns {
    len: usize,
    timestamp: Option<TimestampNanosecondArray>,
    obj_id: Option<UInt64Array>,
    obj_size: Option<UInt32Array>,
    next_access_vtime: Option<Int64Array>,
    op: Option<UInt8Array>,
    ttl: Option<Int32Array>,
    key_size: Option<UInt32Array>,
    value_size: Option<UInt32Array>,
}

impl Columns {
    fn from_batch(batch: &RecordBatch) -> Result<Self, Error> {
        fn col<T: Array + Clone + 'static>(batch: &RecordBatch, name: &str) -> Option<T> {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<T>())
                .cloned()
        }
        for name in ["timestamp", "obj_id", "obj_size", "next_access_vtime"] {
            if let Some(c) = batch.column_by_name(name) {
                if c.null_count() > 0 {
                    return Err(Error::InvalidFormat(format!(
                        "column `{name}` has {} null value(s); it must not contain nulls",
                        c.null_count()
                    )));
                }
            }
        }
        Ok(Self {
            len: batch.num_rows(),
            timestamp: col(batch, "timestamp"),
            obj_id: col(batch, "obj_id"),
            obj_size: col(batch, "obj_size"),
            next_access_vtime: col(batch, "next_access_vtime"),
            op: col(batch, "op"),
            ttl: col(batch, "ttl"),
            key_size: col(batch, "key_size"),
            value_size: col(batch, "value_size"),
        })
    }

    fn entry(&self, i: usize) -> Result<TraceEntry, Error> {
        fn nullable<A, T>(col: &Option<A>, i: usize, get: impl Fn(&A, usize) -> T) -> Option<T>
        where
            A: Array,
        {
            col.as_ref().filter(|a| !a.is_null(i)).map(|a| get(a, i))
        }
        let entry = TraceEntry {
            timestamp: self.timestamp.as_ref().map(|a| a.value(i)).unwrap_or(0),
            obj_id: self.obj_id.as_ref().map(|a| a.value(i)).unwrap_or(0),
            obj_size: self.obj_size.as_ref().map(|a| a.value(i)).unwrap_or(0),
            next_access_vtime: self
                .next_access_vtime
                .as_ref()
                .map(|a| a.value(i))
                .unwrap_or(-1),
            op: nullable(&self.op, i, |a, i| a.value(i)),
            ttl: nullable(&self.ttl, i, |a, i| a.value(i)),
            key_size: nullable(&self.key_size, i, |a, i| a.value(i)),
            value_size: nullable(&self.value_size, i, |a, i| a.value(i)),
        };
        entry.check_sizes()?;
        Ok(entry)
    }
}

/// Check a file's schema against [`trace_schema`]; see [`TraceReader::open`].
fn check_columns(file_schema: &Schema) -> Result<(), Error> {
    for expected in trace_schema().fields() {
        let name = expected.name();
        match file_schema.field_with_name(name) {
            Ok(found) => {
                let ok = match (found.data_type(), expected.data_type()) {
                    (DataType::Timestamp(a, _), DataType::Timestamp(b, _)) => a == b,
                    // pyarrow gives an all-null column this type.
                    (DataType::Null, _) => expected.is_nullable(),
                    (a, b) => a == b,
                };
                if !ok {
                    let wanted = match expected.data_type() {
                        DataType::Timestamp(..) => {
                            "Timestamp(ns) with or without a timezone".to_string()
                        }
                        other => other.to_string(),
                    };
                    return Err(Error::InvalidFormat(format!(
                        "column `{name}` has type {}, expected {wanted}",
                        found.data_type(),
                    )));
                }
            }
            Err(_) if matches!(name.as_str(), "timestamp" | "obj_id" | "obj_size") => {
                return Err(Error::InvalidFormat(format!(
                    "required column `{name}` is missing"
                )));
            }
            Err(_) => {}
        }
    }
    Ok(())
}

impl TraceReader {
    /// Open a Parquet trace file.
    ///
    /// Reads the footer only; row groups are decoded on demand as the
    /// iterator advances.
    ///
    /// The file's columns are checked against [`trace_schema`]:
    ///
    /// - `timestamp`, `obj_id` and `obj_size` must be present. A missing
    ///   `next_access_vtime` reads as `-1`, a missing `op`, `ttl`, `key_size`
    ///   or `value_size` as `None`.
    /// - A column named in the schema must have the schema's Arrow type
    ///   (`timestamp` may carry any timezone; the nullable columns may have
    ///   type `Null`, which reads as `None`). Otherwise `open` returns
    ///   [`Error::InvalidFormat`] naming the column, the type found and the
    ///   type expected.
    /// - Columns that are not in the schema are ignored.
    /// - A null in `timestamp`, `obj_id`, `obj_size` or `next_access_vtime`
    ///   makes the iterator return [`Error::InvalidFormat`] naming the column.
    /// - A row that breaks the size rule (see [`TraceEntry::check_sizes`])
    ///   makes the iterator return [`Error::InvalidFormat`].
    ///
    /// After an error the iterator returns `None`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, Error> {
        let file = File::open(path)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        check_columns(builder.schema())?;
        let total_entries = usize::try_from(builder.metadata().file_metadata().num_rows())
            .map_err(|_| Error::InvalidFormat("negative row count in footer".into()))?;
        let metadata = builder
            .metadata()
            .file_metadata()
            .key_value_metadata()
            .into_iter()
            .flatten()
            .filter(|kv| kv.key != ARROW_SCHEMA_KEY)
            .filter_map(|kv| Some((kv.key.clone(), kv.value.clone()?)))
            .collect();
        let batches = builder.with_batch_size(READ_BATCH_SIZE).build()?;
        Ok(Self {
            batches,
            total_entries,
            metadata,
            current: None,
            row_idx: 0,
            failed: false,
        })
    }

    /// The file's key-value metadata, without the `ARROW:schema` entry that
    /// the Parquet writer adds itself. Pass the pairs to
    /// [`TraceWriter::append_key_value_metadata`] to carry them to another
    /// file.
    pub fn key_value_metadata(&self) -> &BTreeMap<String, String> {
        &self.metadata
    }

    /// Total number of entries in the file, from the Parquet footer.
    pub fn total_entries(&self) -> usize {
        self.total_entries
    }

    /// Advance to the next non-empty batch. `Ok(false)` at end of file.
    fn next_batch(&mut self) -> Result<bool, Error> {
        loop {
            match self.batches.next() {
                Some(Ok(batch)) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    self.current = Some(Columns::from_batch(&batch)?);
                    self.row_idx = 0;
                    return Ok(true);
                }
                Some(Err(e)) => return Err(e.into()),
                None => {
                    self.current = None;
                    return Ok(false);
                }
            }
        }
    }
}

impl Iterator for TraceReader {
    type Item = Result<TraceEntry, Error>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let exhausted = match &self.current {
            Some(cols) => self.row_idx >= cols.len,
            None => true,
        };
        if exhausted {
            match self.next_batch() {
                Ok(true) => {}
                Ok(false) => return None,
                Err(e) => {
                    self.failed = true;
                    return Some(Err(e));
                }
            }
        }
        let cols = self.current.as_ref()?;
        let i = self.row_idx;
        self.row_idx += 1;
        let entry = cols.entry(i);
        if entry.is_err() {
            self.failed = true;
        }
        Some(entry)
    }
}
// ---------------------------------------------------------------------------
// Parquet writer
// ---------------------------------------------------------------------------

/// Writes trace entries to a Parquet file.
pub struct TraceWriter {
    writer: ArrowWriter<File>,
    schema: Arc<Schema>,
    // Column buffers
    timestamps: Vec<i64>,
    obj_ids: Vec<u64>,
    obj_sizes: Vec<u32>,
    next_access_vtimes: Vec<i64>,
    ops: Vec<Option<u8>>,
    ttls: Vec<Option<i32>>,
    key_sizes: Vec<Option<u32>>,
    value_sizes: Vec<Option<u32>>,
    batch_size: usize,
}

impl TraceWriter {
    /// Create a new Parquet trace writer.
    pub fn create(path: impl AsRef<Path>, batch_size: usize) -> Result<Self, Error> {
        let schema = Arc::new(trace_schema());
        let file = File::create(path)?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(Default::default()))
            .build();
        let writer = ArrowWriter::try_new(file, schema.clone(), Some(props))?;

        Ok(Self {
            writer,
            schema,
            timestamps: Vec::with_capacity(batch_size),
            obj_ids: Vec::with_capacity(batch_size),
            obj_sizes: Vec::with_capacity(batch_size),
            next_access_vtimes: Vec::with_capacity(batch_size),
            ops: Vec::with_capacity(batch_size),
            ttls: Vec::with_capacity(batch_size),
            key_sizes: Vec::with_capacity(batch_size),
            value_sizes: Vec::with_capacity(batch_size),
            batch_size,
        })
    }

    /// Add a key-value pair to the Parquet file footer. Pairs appended any
    /// time before [`finish`](Self::finish) are written.
    pub fn append_key_value_metadata(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.writer
            .append_key_value_metadata(KeyValue::new(key.into(), value.into()));
    }

    /// Append a single entry (buffered; flushed in batches).
    ///
    /// An entry that breaks the size rule ([`TraceEntry::check_sizes`]) is
    /// refused with [`Error::InvalidFormat`] and nothing is buffered.
    pub fn write(&mut self, entry: &TraceEntry) -> Result<(), Error> {
        entry.check_sizes()?;
        self.timestamps.push(entry.timestamp);
        self.obj_ids.push(entry.obj_id);
        self.obj_sizes.push(entry.obj_size);
        self.next_access_vtimes.push(entry.next_access_vtime);
        self.ops.push(entry.op);
        self.ttls.push(entry.ttl);
        self.key_sizes.push(entry.key_size);
        self.value_sizes.push(entry.value_size);

        if self.timestamps.len() >= self.batch_size {
            self.flush_batch()?;
        }
        Ok(())
    }

    fn flush_batch(&mut self) -> Result<(), Error> {
        if self.timestamps.is_empty() {
            return Ok(());
        }

        let arrays: Vec<ArrayRef> = vec![
            Arc::new(
                TimestampNanosecondArray::from(std::mem::take(&mut self.timestamps))
                    .with_timezone("UTC"),
            ),
            Arc::new(UInt64Array::from(std::mem::take(&mut self.obj_ids))),
            Arc::new(UInt32Array::from(std::mem::take(&mut self.obj_sizes))),
            Arc::new(Int64Array::from(std::mem::take(
                &mut self.next_access_vtimes,
            ))),
            Arc::new(UInt8Array::from(std::mem::take(&mut self.ops))),
            Arc::new(Int32Array::from(std::mem::take(&mut self.ttls))),
            Arc::new(UInt32Array::from(std::mem::take(&mut self.key_sizes))),
            Arc::new(UInt32Array::from(std::mem::take(&mut self.value_sizes))),
        ];

        let batch = RecordBatch::try_new(self.schema.clone(), arrays)?;
        self.writer.write(&batch)?;
        Ok(())
    }

    /// Flush remaining buffered entries and close the file.
    pub fn finish(mut self) -> Result<(), Error> {
        self.flush_batch()?;
        self.writer.close()?;
        Ok(())
    }

    /// Like [`finish`](Self::finish), then flush the file to stable storage
    /// (`File::sync_all`) before returning.
    pub fn finish_synced(mut self) -> Result<(), Error> {
        self.flush_batch()?;
        self.writer.into_inner()?.sync_all()?;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Write a file with the given columns, bypassing `TraceWriter`.
    fn write_columns(path: &Path, cols: Vec<(&str, ArrayRef, bool)>) {
        let fields: Vec<Field> = cols
            .iter()
            .map(|(n, a, nullable)| Field::new(*n, a.data_type().clone(), *nullable))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let batch =
            RecordBatch::try_new(schema.clone(), cols.into_iter().map(|c| c.1).collect()).unwrap();
        let mut w = ArrowWriter::try_new(File::create(path).unwrap(), schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }

    fn ts(n: usize) -> ArrayRef {
        Arc::new(TimestampNanosecondArray::from(vec![1i64; n]).with_timezone("UTC"))
    }

    fn open_err(path: &Path) -> String {
        match TraceReader::open(path) {
            Err(e) => e.to_string(),
            Ok(_) => panic!("open succeeded"),
        }
    }

    #[test]
    fn open_refuses_column_with_wrong_type() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        write_columns(
            &path,
            vec![
                ("timestamp", ts(2), false),
                ("obj_id", Arc::new(UInt64Array::from(vec![1, 2])), false),
                ("obj_size", Arc::new(Int64Array::from(vec![5, 6])), false),
            ],
        );
        let msg = open_err(&path);
        assert!(
            msg.contains("obj_size") && msg.contains("Int64") && msg.contains("UInt32"),
            "{msg}"
        );
    }

    #[test]
    fn open_refuses_missing_required_column() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        write_columns(
            &path,
            vec![
                ("timestamp", ts(2), false),
                ("obj_id", Arc::new(UInt64Array::from(vec![1, 2])), false),
            ],
        );
        let msg = open_err(&path);
        assert!(msg.contains("obj_size") && msg.contains("missing"), "{msg}");

        for missing in ["timestamp", "obj_id"] {
            let cols: Vec<(&str, ArrayRef, bool)> = vec![
                ("timestamp", ts(2), false),
                ("obj_id", Arc::new(UInt64Array::from(vec![1, 2])), false),
                ("obj_size", Arc::new(UInt32Array::from(vec![5, 6])), false),
            ];
            let cols = cols.into_iter().filter(|c| c.0 != missing).collect();
            write_columns(&path, cols);
            let msg = open_err(&path);
            assert!(msg.contains(missing) && msg.contains("missing"), "{msg}");
        }
    }

    #[test]
    fn open_refuses_microsecond_timestamps() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        let us = arrow::array::TimestampMicrosecondArray::from(vec![1i64, 2]);
        write_columns(
            &path,
            vec![
                ("timestamp", Arc::new(us), false),
                ("obj_id", Arc::new(UInt64Array::from(vec![1, 2])), false),
                ("obj_size", Arc::new(UInt32Array::from(vec![5, 6])), false),
            ],
        );
        let msg = open_err(&path);
        assert!(
            msg.contains("timestamp") && msg.contains("Timestamp(ns)"),
            "{msg}"
        );
    }

    #[test]
    fn null_typed_columns_are_accepted_only_where_nullable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        let null = || Arc::new(arrow::array::NullArray::new(2)) as ArrayRef;
        let ids = || Arc::new(UInt64Array::from(vec![1, 2])) as ArrayRef;
        let sizes = || Arc::new(UInt32Array::from(vec![5, 6])) as ArrayRef;
        write_columns(
            &path,
            vec![
                ("timestamp", ts(2), false),
                ("obj_id", ids(), false),
                ("obj_size", sizes(), false),
                ("op", null(), true),
                ("ttl", null(), true),
                ("key_size", null(), true),
                ("value_size", null(), true),
            ],
        );
        let rows: Vec<TraceEntry> = TraceReader::open(&path)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|r| r.op.is_none() && r.ttl.is_none()));
        assert!(rows
            .iter()
            .all(|r| r.key_size.is_none() && r.value_size.is_none()));

        write_columns(
            &path,
            vec![
                ("timestamp", ts(2), false),
                ("obj_id", ids(), false),
                ("obj_size", null(), true),
            ],
        );
        assert!(open_err(&path).contains("obj_size"));
    }

    #[test]
    fn open_accepts_missing_optional_columns_and_any_timezone() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        write_columns(
            &path,
            vec![
                (
                    "timestamp",
                    Arc::new(TimestampNanosecondArray::from(vec![9i64, 10])),
                    false,
                ),
                ("obj_id", Arc::new(UInt64Array::from(vec![1, 2])), false),
                ("obj_size", Arc::new(UInt32Array::from(vec![5, 6])), false),
            ],
        );
        let rows: Vec<TraceEntry> = TraceReader::open(&path)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1].obj_size, 6);
        assert_eq!(rows[1].next_access_vtime, -1);
        assert_eq!(rows[1].op, None);
    }

    #[test]
    fn null_in_required_column_is_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        write_columns(
            &path,
            vec![
                ("timestamp", ts(2), false),
                ("obj_id", Arc::new(UInt64Array::from(vec![1, 2])), false),
                (
                    "obj_size",
                    Arc::new(UInt32Array::from(vec![Some(5), None])),
                    true,
                ),
            ],
        );
        let first = TraceReader::open(&path).unwrap().next().unwrap();
        let msg = first.unwrap_err().to_string();
        assert!(msg.contains("obj_size") && msg.contains("null"), "{msg}");
    }

    #[test]
    fn extra_columns_are_ignored_by_the_reader() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        write_columns(
            &path,
            vec![
                ("timestamp", ts(1), false),
                ("obj_id", Arc::new(UInt64Array::from(vec![1])), false),
                ("obj_size", Arc::new(UInt32Array::from(vec![5])), false),
                ("extra", Arc::new(UInt32Array::from(vec![7])), false),
            ],
        );
        assert_eq!(TraceReader::open(&path).unwrap().count(), 1);
    }

    #[test]
    fn parquet_write_read_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.parquet");

        let mut a = TraceEntry::new(1, 100, 64);
        a.next_access_vtime = 3;
        a.op = Some(1);
        a.ttl = Some(300);
        a.key_size = Some(10);
        a.value_size = Some(54);
        let mut b = TraceEntry::new(2, 200, 128);
        b.value_size = Some(0);
        let mut c = TraceEntry::new(3, 100, 64);
        c.op = Some(9); // DELETE
        c.key_size = Some(10);
        let entries = vec![a, b, c];

        // Write
        let mut writer = TraceWriter::create(&path, 1024).unwrap();
        for e in &entries {
            writer.write(e).unwrap();
        }
        writer.finish().unwrap();

        // Read back and verify values
        let reader = TraceReader::open(&path).unwrap();
        assert_eq!(reader.total_entries(), 3);
        let read_entries: Vec<TraceEntry> = reader.collect::<Result<_, _>>().unwrap();

        for (orig, read) in entries.iter().zip(read_entries.iter()) {
            assert_eq!(orig.timestamp, read.timestamp);
            assert_eq!(orig.obj_id, read.obj_id);
            assert_eq!(orig.obj_size, read.obj_size);
            assert_eq!(orig.next_access_vtime, read.next_access_vtime);
            assert_eq!(orig.op, read.op);
            assert_eq!(orig.ttl, read.ttl);
        }
        assert_eq!(read_entries, entries);
    }

    #[test]
    fn parquet_schema_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("schema_check.parquet");

        let mut writer = TraceWriter::create(&path, 1024).unwrap();
        writer
            .write(&TraceEntry::new(1_700_000_000_000_000_000, 1, 64))
            .unwrap();
        writer.finish().unwrap();

        // Re-open and inspect the Parquet schema directly
        let file = File::open(&path).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let arrow_schema = builder.schema();

        // Column names
        let names: Vec<&str> = arrow_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(
            names,
            &[
                "timestamp",
                "obj_id",
                "obj_size",
                "next_access_vtime",
                "op",
                "ttl",
                "key_size",
                "value_size"
            ]
        );

        // Timestamp column carries Nanosecond + UTC metadata
        let ts_field = arrow_schema.field_with_name("timestamp").unwrap();
        assert_eq!(
            *ts_field.data_type(),
            DataType::Timestamp(TimeUnit::Nanosecond, Some(Arc::from("UTC")))
        );
        assert!(!ts_field.is_nullable());
    }

    /// A file with many row groups must stream through in order, with the
    /// footer's row count available before the first row is decoded.
    #[test]
    fn reader_streams_across_row_groups() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("multi.parquet");

        // Force small row groups so the file has many of them.
        const ROWS: usize = 10_000;
        const ROW_GROUP: usize = 512;
        let schema = Arc::new(trace_schema());
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(ROW_GROUP))
            .build();
        let mut writer =
            ArrowWriter::try_new(File::create(&path).unwrap(), schema.clone(), Some(props))
                .unwrap();
        let ids: Vec<u64> = (0..ROWS as u64).collect();
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(
                    TimestampNanosecondArray::from(
                        ids.iter().map(|&i| i as i64).collect::<Vec<_>>(),
                    )
                    .with_timezone("UTC"),
                ),
                Arc::new(UInt64Array::from(ids.clone())),
                Arc::new(UInt32Array::from(vec![1u32; ROWS])),
                Arc::new(Int64Array::from(vec![-1i64; ROWS])),
                Arc::new(UInt8Array::from(vec![None::<u8>; ROWS])),
                Arc::new(Int32Array::from(vec![None::<i32>; ROWS])),
                Arc::new(UInt32Array::from(vec![None::<u32>; ROWS])),
                Arc::new(UInt32Array::from(vec![None::<u32>; ROWS])),
            ],
        )
        .unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let reader = TraceReader::open(&path).unwrap();
        assert_eq!(reader.total_entries(), ROWS);
        let mut n = 0u64;
        for entry in reader {
            let entry = entry.unwrap();
            assert_eq!(entry.obj_id, n, "rows must arrive in file order");
            assert_eq!(entry.timestamp, n as i64);
            assert_eq!(entry.op, None);
            n += 1;
        }
        assert_eq!(n as usize, ROWS);
    }

    #[test]
    fn size_columns_of_the_wrong_type_are_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        for name in ["key_size", "value_size"] {
            write_columns(
                &path,
                vec![
                    ("timestamp", ts(1), false),
                    ("obj_id", Arc::new(UInt64Array::from(vec![1])), false),
                    ("obj_size", Arc::new(UInt32Array::from(vec![5])), false),
                    (name, Arc::new(UInt64Array::from(vec![1])), true),
                ],
            );
            let msg = open_err(&path);
            assert!(
                msg.contains(name) && msg.contains("UInt64") && msg.contains("UInt32"),
                "{msg}"
            );
        }
    }

    /// A file written before `key_size` and `value_size` existed (the six
    /// columns `op` and `ttl` included) reads them as `None`.
    #[test]
    fn six_column_file_reads_sizes_as_none() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.parquet");
        write_columns(
            &path,
            vec![
                ("timestamp", ts(1), false),
                ("obj_id", Arc::new(UInt64Array::from(vec![42])), false),
                ("obj_size", Arc::new(UInt32Array::from(vec![300])), false),
                (
                    "next_access_vtime",
                    Arc::new(Int64Array::from(vec![-1])),
                    false,
                ),
                ("op", Arc::new(UInt8Array::from(vec![Some(3)])), true),
                ("ttl", Arc::new(Int32Array::from(vec![Some(60)])), true),
            ],
        );
        let rows: Vec<TraceEntry> = TraceReader::open(&path)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let mut want = TraceEntry::new(1, 42, 300);
        want.op = Some(3);
        want.ttl = Some(60);
        assert_eq!(rows, vec![want]);
    }

    /// (key_size, value_size, obj_size) that break the size rule: a sum
    /// that differs, a part larger than `obj_size`, and a sum past u32.
    const BAD_SIZES: [(Option<u32>, Option<u32>, u32); 5] = [
        (Some(3), Some(4), 8),
        (Some(9), None, 8),
        (None, Some(9), 8),
        (Some(u32::MAX), Some(1), 0),
        (Some(u32::MAX), Some(u32::MAX), u32::MAX),
    ];

    #[test]
    fn size_rule_holds_for_good_rows() {
        for (k, v, o) in [
            (Some(3), Some(5), 8),
            (Some(0), Some(0), 0),
            (Some(8), None, 8),
            (None, Some(8), 8),
            (Some(2), None, 8),
            (None, Some(0), 8),
            (None, None, 8),
            (Some(u32::MAX), Some(0), u32::MAX),
        ] {
            let mut e = TraceEntry::new(0, 1, o);
            e.key_size = k;
            e.value_size = v;
            assert!(e.check_sizes().is_ok(), "{k:?} {v:?} {o}");
        }
    }

    #[test]
    fn writer_refuses_a_row_that_breaks_the_size_rule() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        for (k, v, o) in BAD_SIZES {
            let mut w = TraceWriter::create(&path, 16).unwrap();
            let mut e = TraceEntry::new(0, 77, o);
            e.key_size = k;
            e.value_size = v;
            let msg = w.write(&e).unwrap_err().to_string();
            let show = |x: Option<u32>| x.map_or("null".to_string(), |x| x.to_string());
            for part in [
                "obj_id 77".to_string(),
                format!("key_size {}", show(k)),
                format!("value_size {}", show(v)),
                format!("obj_size {o}"),
            ] {
                assert!(msg.contains(&part), "{k:?} {v:?} {o}: {msg}");
            }
            w.finish().unwrap();
            assert_eq!(TraceReader::open(&path).unwrap().count(), 0);
        }
    }

    #[test]
    fn reader_refuses_a_row_that_breaks_the_size_rule() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.parquet");
        for (k, v, o) in BAD_SIZES {
            // Row 0 is good, row 1 breaks the rule, row 2 is good again.
            write_columns(
                &path,
                vec![
                    ("timestamp", ts(3), false),
                    ("obj_id", Arc::new(UInt64Array::from(vec![1, 77, 2])), false),
                    (
                        "obj_size",
                        Arc::new(UInt32Array::from(vec![1, o, 1])),
                        false,
                    ),
                    (
                        "key_size",
                        Arc::new(UInt32Array::from(vec![None, k, None])),
                        true,
                    ),
                    (
                        "value_size",
                        Arc::new(UInt32Array::from(vec![Some(1), v, None])),
                        true,
                    ),
                ],
            );
            let mut r = TraceReader::open(&path).unwrap();
            assert_eq!(r.next().unwrap().unwrap().obj_id, 1);
            let msg = r.next().unwrap().unwrap_err().to_string();
            assert!(
                msg.contains("obj_id 77") && msg.contains(&format!("obj_size {o}")),
                "{k:?} {v:?} {o}: {msg}"
            );
            assert!(r.next().is_none(), "the iterator stops after the error");
        }
    }

    #[test]
    fn op_classification() {
        assert!(Op::Get.is_read());
        assert!(Op::Read.is_read());
        assert!(Op::Nop.is_read());
        assert!(!Op::Get.is_write());
        assert!(!Op::Get.is_delete());

        assert!(Op::Set.is_write());
        assert!(Op::Add.is_write());
        assert!(Op::Incr.is_write());
        assert!(!Op::Set.is_read());

        assert!(Op::Delete.is_delete());
        assert!(!Op::Delete.is_read());
        assert!(!Op::Delete.is_write());
    }
}
