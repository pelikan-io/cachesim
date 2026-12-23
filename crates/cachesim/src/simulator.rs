//! Cache simulation engine.
//!
//! Replays a Parquet trace against a [`segcache::Segcache`] instance and
//! collects hit/miss statistics.
//!
//! ## Simulation model
//!
//! * **Read** operations (GET, READ, …): look up the object; on a miss the
//!   object is inserted ("demand-fetch").
//! * **Write** operations (SET, ADD, …): unconditionally insert/overwrite.
//! * **Delete** operations: remove the object from the cache.
//! * When no `op` column is present in the trace every request is treated as a
//!   read.
//!
//! ## Limitations
//!
//! TTL-based expiration uses wall-clock time inside segcache, not the trace
//! timestamps.  Accurate TTL simulation would require a virtual-clock
//! integration with segcache which is not yet available.

use std::path::Path;
use std::time::Duration;

use cuckoo_cache::CuckooCache;
use segcache::{Segcache, SegcacheError};

use crate::oracle::{OracleCache, OraclePolicy};
use crate::trace::{Op, TraceReader};
use crate::{CuckooPolicy, Error, SegcachePolicy};

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Parameters for a simulation run.
#[derive(Debug, Clone)]
pub struct SimConfig {
    /// Total cache heap size in bytes. When changing it, set `hash_power` to
    /// [`default_hash_power`]`(cache_size)` too.
    pub cache_size: usize,
    /// Segment size in bytes (segcache granularity).
    pub segment_size: i32,
    /// Hash table power: the table has 2^`hash_power` slots, one per object,
    /// and takes 2^(`hash_power` + 3) bytes. See [`default_hash_power`].
    pub hash_power: u8,
    /// Eviction policy.
    pub eviction: SegcachePolicy,
    /// Default TTL applied when the trace entry has no TTL (seconds, 0 = no
    /// expiration).
    pub default_ttl: u32,
    /// Objects larger than this are skipped (bytes).
    pub max_obj_size: u32,
}

/// Smallest hash power [`default_hash_power`] returns.
pub const MIN_DEFAULT_HASH_POWER: u8 = 16;

/// Largest hash power [`default_hash_power`] returns. Segcache's locations
/// address at most 2^18 - 2 segments of 8 MiB, just under
/// 2 TiB (2^41 bytes); 2^41 / 64 is 2^35.
pub const MAX_DEFAULT_HASH_POWER: u8 = 35;

/// The hash power for a segcache heap of `cache_size` bytes: the smallest
/// power whose table holds `cache_size / 64` objects, clamped to
/// [`MIN_DEFAULT_HASH_POWER`]..=[`MAX_DEFAULT_HASH_POWER`].
///
/// A table of power N has 2^N slots (2^(N - 3) buckets of eight 8-byte
/// slots), so it holds at most 2^N objects and takes 2^(N + 3) bytes: between
/// an eighth and a quarter of the heap's size when the rule is not clamped.
/// Each key may use a slot in one of two buckets; an insert fails when both
/// are full, which can happen before every slot is used.
pub fn default_hash_power(cache_size: usize) -> u8 {
    let objects = (cache_size / 64) as u64;
    let power = objects.next_power_of_two().trailing_zeros();
    power.clamp(MIN_DEFAULT_HASH_POWER as u32, MAX_DEFAULT_HASH_POWER as u32) as u8
}

/// The most segments a segcache heap can have (segcache's
/// `Location::MAX_SEGMENTS`, which is private).
const MAX_SEGCACHE_SEGMENTS: usize = (1 << 18) - 2;

/// Check that segcache can build a heap of `cache_size` bytes in segments of
/// `segment_size` bytes. [`simulate_segcache`] calls it before it builds the
/// cache, because segcache allocates the hash table before it checks the heap.
/// A refusal is an `InvalidInput` error.
pub fn check_segcache_heap(cache_size: usize, segment_size: i32) -> std::io::Result<()> {
    let refuse = |m: String| Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, m));
    let seg = match usize::try_from(segment_size) {
        Ok(seg) if seg >= 16 && seg.is_multiple_of(8) => seg,
        _ => {
            return refuse(format!(
                "segment size {segment_size} is not a multiple of 8 of at least 16"
            ))
        }
    };
    if cache_size == 0 || !cache_size.is_multiple_of(seg) {
        return refuse(format!(
            "cache size {cache_size} is not a nonzero multiple of the segment size {seg}"
        ));
    }
    let segments = cache_size / seg;
    if segments > MAX_SEGCACHE_SEGMENTS {
        return refuse(format!(
            "cache size {cache_size} has {segments} segments of {seg} bytes, more than \
             segcache's limit of {MAX_SEGCACHE_SEGMENTS}; use a larger segment size"
        ));
    }
    Ok(())
}

/// `cache_size` is 64 MiB and `hash_power` is
/// `default_hash_power(cache_size)`, which is 20. A caller that changes
/// `cache_size` keeps power 20 unless it sets `hash_power` too.
impl Default for SimConfig {
    fn default() -> Self {
        let cache_size = 64 * 1024 * 1024; // 64 MiB
        Self {
            cache_size,
            segment_size: 1024 * 1024, // 1 MiB
            hash_power: default_hash_power(cache_size),
            eviction: SegcachePolicy::Fifo,
            default_ttl: 0,
            max_obj_size: 1024 * 1024, // 1 MiB
        }
    }
}

// ---------------------------------------------------------------------------
// Results
// ---------------------------------------------------------------------------

/// Aggregate statistics from a simulation run.
#[derive(Debug, Clone, Default)]
pub struct SimResult {
    pub total_requests: u64,
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub insert_failures: u64,
    /// The part of `insert_failures` where the hash table had no free slot for
    /// the key (segcache's `HashTableInsertEx`); a larger hash power reduces
    /// it. Always 0 for the other engines.
    pub hash_table_full: u64,
    pub deletes: u64,
    /// Requests skipped because `obj_size > max_obj_size`.
    pub skipped: u64,
}

impl SimResult {
    /// Hit rate in the range `[0.0, 1.0]`.
    pub fn hit_rate(&self) -> f64 {
        let lookups = self.hits + self.misses;
        if lookups == 0 {
            return 0.0;
        }
        self.hits as f64 / lookups as f64
    }

    /// Count one segcache insert by its outcome.
    fn count_segcache_insert(&mut self, outcome: Result<(), SegcacheError>) {
        match outcome {
            Ok(()) => self.inserts += 1,
            Err(e) => {
                self.insert_failures += 1;
                if e == SegcacheError::HashTableInsertEx {
                    self.hash_table_full += 1;
                }
            }
        }
    }

    /// Miss rate (`1.0 − hit_rate`).
    pub fn miss_rate(&self) -> f64 {
        1.0 - self.hit_rate()
    }
}

impl std::fmt::Display for SimResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "Simulation Results")?;
        writeln!(f, "  total requests:  {}", self.total_requests)?;
        writeln!(f, "  hits:            {}", self.hits)?;
        writeln!(f, "  misses:          {}", self.misses)?;
        writeln!(f, "  hit rate:        {:.4}%", self.hit_rate() * 100.0)?;
        writeln!(f, "  inserts:         {}", self.inserts)?;
        writeln!(f, "  insert failures: {}", self.insert_failures)?;
        writeln!(f, "    hash table:    {}", self.hash_table_full)?;
        writeln!(f, "  deletes:         {}", self.deletes)?;
        write!(f, "  skipped:         {}", self.skipped)
    }
}

// ---------------------------------------------------------------------------
// Simulation entry point
// ---------------------------------------------------------------------------

/// Run a cache simulation by replaying `trace_path` against segcache.
pub fn simulate_segcache(
    trace_path: impl AsRef<Path>,
    config: &SimConfig,
) -> Result<SimResult, Error> {
    let reader = TraceReader::open(trace_path)?;

    check_segcache_heap(config.cache_size, config.segment_size)?;
    let cache = Segcache::builder()
        .heap_size(config.cache_size)
        .segment_size(config.segment_size)
        .hash_power(config.hash_power)
        .eviction(config.eviction.into())
        .build()?;

    let default_ttl = if config.default_ttl == 0 {
        Duration::ZERO
    } else {
        Duration::from_secs(config.default_ttl as u64)
    };

    // Pre-allocated zero buffer used as the value payload for inserts.
    // The actual bytes are irrelevant – only the *size* matters for eviction
    // pressure.
    let value_buf = vec![0u8; config.max_obj_size as usize];

    let mut result = SimResult::default();

    for entry in reader {
        let entry = entry?;
        result.total_requests += 1;

        if entry.obj_size > config.max_obj_size || entry.obj_size == 0 {
            result.skipped += 1;
            continue;
        }

        let key = entry.obj_id.to_le_bytes();
        let op = entry.op.map(Op::from_u8).unwrap_or(Op::Get);

        let ttl = entry
            .ttl
            .filter(|&t| t > 0)
            .map(|t| Duration::from_secs(t as u64))
            .unwrap_or(default_ttl);

        let value = &value_buf[..entry.obj_size as usize];

        if op.is_delete() {
            cache.delete(&key);
            result.deletes += 1;
        } else if op.is_write() {
            let inserted = cache.insert(&key, value, None, ttl);
            result.count_segcache_insert(inserted);
        } else {
            // Read / demand-fetch: lookup, insert on miss.
            if cache.get(&key).is_some() {
                result.hits += 1;
            } else {
                result.misses += 1;
                let inserted = cache.insert(&key, value, None, ttl);
                result.count_segcache_insert(inserted);
            }
        }
    }

    Ok(result)
}

// ---------------------------------------------------------------------------
// Cuckoo-cache simulation
// ---------------------------------------------------------------------------

/// Bytes of cuckoo-cache's per-item header (keyvalue's `TINY_ITEM_HDR_SIZE`,
/// which cuckoo-cache does not re-export). The builder requires an item size
/// above it.
pub const CUCKOO_ITEM_HEADER_SIZE: usize = 6;

/// The `max_displace` of [`CuckooConfig::default`] and of cuckoo-cache's
/// builder.
pub const CUCKOO_DEFAULT_MAX_DISPLACE: usize = 2;

/// The deepest `max_displace` the CLI runs without a warning. Displacement
/// runs when all of an insert's candidate slots are occupied, which can
/// happen in a cache with free slots. It searches an occupant's up to three
/// other slots per level (fewer when hashes collide), depth first, so on a
/// full cache each level beyond this makes the run about 3 times slower. A
/// very large depth can also overflow the stack.
pub const CUCKOO_MAX_QUIET_DISPLACE: usize = 6;

/// Check that cuckoo-cache can build a cache of `nitem` slots of `item_size`
/// bytes. [`simulate_cuckoo`] calls it before it builds the cache (after it
/// opens the trace), because the builder panics on these configurations. A
/// refusal is an `InvalidInput` error. The check does not test that the
/// memory is available: a total below `isize::MAX` bytes can still fail to
/// allocate.
pub fn check_cuckoo_config(nitem: usize, item_size: usize) -> std::io::Result<()> {
    let refuse = |m: String| Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, m));
    if item_size <= CUCKOO_ITEM_HEADER_SIZE {
        return refuse(format!(
            "item size {item_size} is not above cuckoo-cache's \
             {CUCKOO_ITEM_HEADER_SIZE}-byte item header"
        ));
    }
    if nitem == 0 {
        return refuse(format!(
            "a cuckoo cache needs at least one item slot of {item_size} bytes; nitem is 0"
        ));
    }
    if nitem
        .checked_mul(item_size)
        .is_none_or(|total| total > isize::MAX as usize)
    {
        return refuse(format!(
            "{nitem} items of {item_size} bytes exceed the largest allocation (isize::MAX bytes)"
        ));
    }
    Ok(())
}

/// Parameters for a cuckoo-cache simulation run.
#[derive(Debug, Clone)]
pub struct CuckooConfig {
    /// Number of item slots in the cache; at least 1.
    pub nitem: usize,
    /// Fixed byte size per item slot, above [`CUCKOO_ITEM_HEADER_SIZE`]. An
    /// object fits when the header, its 8-byte key and its value do.
    pub item_size: usize,
    /// Maximum displacement depth before eviction. When all of an insert's
    /// candidate slots are occupied, which can happen in a cache with free
    /// slots, it searches the occupant's up to three other slots per level,
    /// depth first, so on a full cache each level costs about 3 times the
    /// one before. A very large depth can overflow the stack.
    pub max_displace: usize,
    /// Eviction policy.
    pub eviction: CuckooPolicy,
    /// Default TTL applied when the trace entry has no TTL (seconds, 0 = no
    /// expiration).
    pub default_ttl: u32,
    /// Maximum TTL the cache will accept (seconds).
    pub max_ttl: u32,
    /// Objects larger than this are skipped (bytes).
    pub max_obj_size: u32,
}

impl Default for CuckooConfig {
    fn default() -> Self {
        Self {
            nitem: 65_536,
            item_size: 64,
            max_displace: CUCKOO_DEFAULT_MAX_DISPLACE,
            eviction: CuckooPolicy::Random,
            default_ttl: 0,
            max_ttl: 2_592_000, // 30 days
            max_obj_size: 1024 * 1024,
        }
    }
}

/// Run a cache simulation by replaying `trace_path` against cuckoo-cache.
/// A configuration [`check_cuckoo_config`] refuses is an `Error::Io` of kind
/// `InvalidInput`.
pub fn simulate_cuckoo(
    trace_path: impl AsRef<Path>,
    config: &CuckooConfig,
) -> Result<SimResult, Error> {
    let reader = TraceReader::open(trace_path)?;

    check_cuckoo_config(config.nitem, config.item_size)?;

    let mut cache = CuckooCache::builder()
        .nitem(config.nitem)
        .item_size(config.item_size)
        .max_displace(config.max_displace)
        .policy(config.eviction.into())
        .max_ttl(config.max_ttl)
        .build();

    let default_ttl = if config.default_ttl == 0 {
        Duration::ZERO
    } else {
        Duration::from_secs(config.default_ttl as u64)
    };

    let value_buf = vec![0u8; config.max_obj_size as usize];

    let mut result = SimResult::default();

    for entry in reader {
        let entry = entry?;
        result.total_requests += 1;

        if entry.obj_size > config.max_obj_size || entry.obj_size == 0 {
            result.skipped += 1;
            continue;
        }

        let key = entry.obj_id.to_le_bytes();
        let op = entry.op.map(Op::from_u8).unwrap_or(Op::Get);

        let ttl = entry
            .ttl
            .filter(|&t| t > 0)
            .map(|t| Duration::from_secs(t as u64))
            .unwrap_or(default_ttl);

        let value = &value_buf[..entry.obj_size as usize];

        if op.is_delete() {
            cache.delete(&key);
            result.deletes += 1;
        } else if op.is_write() {
            match cache.insert(&key, value, ttl) {
                Ok(()) => result.inserts += 1,
                Err(_) => result.insert_failures += 1,
            }
        } else {
            if cache.get(&key).is_some() {
                result.hits += 1;
            } else {
                result.misses += 1;
                match cache.insert(&key, value, ttl) {
                    Ok(()) => result.inserts += 1,
                    Err(_) => result.insert_failures += 1,
                }
            }
        }
    }

    Ok(result)
}

// ---------------------------------------------------------------------------
// Oracle simulation
// ---------------------------------------------------------------------------

/// Run an oracle (offline-optimal) simulation.
///
/// Unlike [`simulate_segcache`], this does not use segcache — it uses an
/// [`OracleCache`] backed by the `next_access_vtime` field in the trace.
/// Segcache-specific knobs (segment size, hash power, TTL) do not apply.
///
/// Returns [`Error::InvalidFormat`] naming `cachesim annotate` when no row has
/// a non-negative `next_access_vtime` and the trace requested an object that
/// was still in the cache: a read that hit, or a write to a cached object.
/// Both mean the object has a later request, so the all `-1` column is
/// missing data and the oracle result would be meaningless. A trace in which
/// no object is requested twice has `-1` in every row legitimately and
/// simulates normally.
///
/// The check misses a trace in which no request found its object in the
/// cache, because the object had been evicted or deleted, or was larger than
/// the cache. A value of `i64::MAX` counts as annotated. Detecting every such
/// trace would need a set of all ids seen, which grows with the number of
/// distinct objects.
pub fn simulate_oracle(
    trace_path: impl AsRef<Path>,
    capacity: usize,
    policy: OraclePolicy,
) -> Result<SimResult, Error> {
    let reader = TraceReader::open(trace_path)?;
    let mut cache = OracleCache::new(capacity, policy);
    let mut result = SimResult::default();
    // Whether any row has a next access, and whether any request found its
    // object already cached (which proves the object has a later request).
    let mut annotated = false;
    let mut reuse_seen = false;

    for entry in reader {
        let entry = entry?;
        result.total_requests += 1;
        annotated |= entry.next_access_vtime >= 0;

        if entry.obj_size == 0 {
            result.skipped += 1;
            continue;
        }

        let op = entry.op.map(Op::from_u8).unwrap_or(Op::Get);

        if op.is_delete() {
            cache.remove(entry.obj_id);
            result.deletes += 1;
        } else if op.is_write() {
            reuse_seen |= cache.contains(entry.obj_id);
            cache.insert(entry.obj_id, entry.obj_size, entry.next_access_vtime);
            result.inserts += 1;
        } else {
            // Read: lookup (updating oracle data on hit), demand-fetch on miss.
            if cache.lookup(entry.obj_id, entry.next_access_vtime) {
                reuse_seen = true;
                result.hits += 1;
            } else {
                result.misses += 1;
                cache.insert(entry.obj_id, entry.obj_size, entry.next_access_vtime);
                result.inserts += 1;
            }
        }
    }

    if reuse_seen && !annotated {
        return Err(Error::InvalidFormat(
            "trace has no next_access_vtime values (every row is -1) but requests an object more \
             than once; run `cachesim annotate` on it first"
                .into(),
        ));
    }

    Ok(result)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace::{TraceEntry, TraceWriter};

    /// A row with no ttl and no key or value size.
    fn row(
        timestamp: i64,
        obj_id: u64,
        obj_size: u32,
        next_access_vtime: i64,
        op: Option<u8>,
    ) -> TraceEntry {
        let mut e = TraceEntry::new(timestamp, obj_id, obj_size);
        e.next_access_vtime = next_access_vtime;
        e.op = op;
        e
    }

    /// Helper: write a small synthetic trace to a temp Parquet file and return
    /// the path.
    fn write_synthetic_trace(entries: &[TraceEntry]) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("trace.parquet");
        let mut w = TraceWriter::create(&path, 1024).unwrap();
        for e in entries {
            w.write(e).unwrap();
        }
        w.finish().unwrap();
        (dir, path)
    }

    #[test]
    fn default_hash_power_holds_a_64_byte_object_per_64_bytes() {
        // Lower bound: 4 MiB / 64 is 2^16, and anything smaller stays at 16.
        assert_eq!(default_hash_power(0), MIN_DEFAULT_HASH_POWER);
        assert_eq!(default_hash_power(1 << 20), 16);
        assert_eq!(default_hash_power(4 << 20), 16);
        // A power-of-two boundary: 2^18 objects fit power 18, one more needs 19.
        assert_eq!(default_hash_power(16 << 20), 18);
        assert_eq!(default_hash_power((16 << 20) + 64), 19);
        assert_eq!(default_hash_power((16 << 20) + 63), 18);
        assert_eq!(default_hash_power(64 << 30), 30);
        // Upper bound: 2 TiB / 64 is 2^35; larger sizes stay at 35.
        assert_eq!(default_hash_power(2 << 40), MAX_DEFAULT_HASH_POWER);
        assert_eq!(default_hash_power((2 << 40) + 64), 35);
        assert_eq!(default_hash_power(usize::MAX), 35);
        assert_eq!(SimConfig::default().hash_power, 20);
    }

    /// The heap is refused by `check_segcache_heap`, whose text differs from
    /// segcache's, so segcache has not allocated the hash table.
    #[test]
    fn an_invalid_heap_is_refused_before_the_table_is_built() {
        let (_dir, path) = write_synthetic_trace(&[row(0, 1, 64, -1, None)]);
        for (cache_size, segment_size, text) in [
            (
                (MAX_SEGCACHE_SEGMENTS + 1) * 64,
                64,
                "use a larger segment size",
            ),
            (1000, 64, "is not a nonzero multiple of the segment size"),
            (0, 64, "is not a nonzero multiple of the segment size"),
            (1000, 100, "is not a multiple of 8 of at least 16"),
            (1024, 8, "is not a multiple of 8 of at least 16"),
            (1024, 0, "is not a multiple of 8 of at least 16"),
            (1024, -8, "is not a multiple of 8 of at least 16"),
        ] {
            let config = SimConfig {
                cache_size,
                segment_size,
                hash_power: 8,
                ..Default::default()
            };
            let e = simulate_segcache(&path, &config).unwrap_err().to_string();
            assert!(e.contains(text), "{cache_size} {segment_size}: {e}");
        }
        // The largest number of segments is accepted, by segcache too.
        let config = SimConfig {
            cache_size: MAX_SEGCACHE_SEGMENTS * 64,
            segment_size: 64,
            hash_power: 8,
            ..Default::default()
        };
        simulate_segcache(&path, &config).unwrap();
    }

    /// `check_segcache_heap` agrees with segcache's own checks, so a change
    /// of a limit in segcache in either direction fails here.
    #[test]
    fn the_heap_check_agrees_with_segcache() {
        let max = MAX_SEGCACHE_SEGMENTS;
        let sizes = (1..=64).map(|seg| (seg as usize * 4, seg));
        for (cache_size, segment_size) in
            sizes.chain([(0, 64), (1000, 64), (max * 64, 64), ((max + 1) * 64, 64)])
        {
            let built = Segcache::builder()
                .heap_size(cache_size)
                .segment_size(segment_size)
                .hash_power(7)
                .build();
            assert_eq!(
                check_segcache_heap(cache_size, segment_size).is_ok(),
                built.is_ok(),
                "{cache_size} {segment_size}"
            );
        }
    }

    /// Distinct objects beyond the table's slots fail as `hash_table_full`;
    /// with the derived power for the same heap none fail.
    #[test]
    fn a_full_hash_table_is_counted() {
        let entries: Vec<TraceEntry> = (0..2000).map(|i| row(i, i as u64, 64, -1, None)).collect();
        let (_dir, path) = write_synthetic_trace(&entries);
        let small = SimConfig {
            cache_size: 4 * 1024 * 1024,
            hash_power: 8,
            ..Default::default()
        };
        let r = simulate_segcache(&path, &small).unwrap();
        assert!(r.hash_table_full >= 2000 - 256, "{r:?}");
        assert_eq!(r.hash_table_full, r.insert_failures);
        assert!(
            r.to_string()
                .contains(&format!("    hash table:    {}\n", r.hash_table_full)),
            "{r}"
        );
        let derived = SimConfig {
            hash_power: default_hash_power(small.cache_size),
            ..small
        };
        let r = simulate_segcache(&path, &derived).unwrap();
        assert_eq!((r.insert_failures, r.hash_table_full), (0, 0), "{r:?}");
    }

    /// An object larger than a segment fails without counting as a full
    /// hash table.
    #[test]
    fn other_insert_failures_are_not_hash_table_full() {
        let (_dir, path) = write_synthetic_trace(&[row(0, 1, 4096, -1, None)]);
        let config = SimConfig {
            cache_size: 1024 * 1024,
            segment_size: 1024,
            ..Default::default()
        };
        let r = simulate_segcache(&path, &config).unwrap();
        assert_eq!((r.insert_failures, r.hash_table_full), (1, 0), "{r:?}");
    }

    #[test]
    fn all_hits_after_warmup() {
        // Access the same object twice – second access should be a hit.
        let entries: Vec<TraceEntry> = (0..2)
            .map(|i| row(i, 1, 64, if i == 0 { 1 } else { -1 }, None))
            .collect();

        let (_dir, path) = write_synthetic_trace(&entries);

        let config = SimConfig {
            cache_size: 4 * 1024 * 1024,
            segment_size: 1024 * 1024,
            hash_power: 8,
            ..Default::default()
        };

        let result = simulate_segcache(&path, &config).unwrap();
        assert_eq!(result.total_requests, 2);
        assert_eq!(result.misses, 1);
        assert_eq!(result.hits, 1);
        assert!((result.hit_rate() - 0.5).abs() < 1e-9);
    }

    #[test]
    fn oversized_objects_are_skipped() {
        let entries = vec![row(0, 1, 2_000_000, -1, None)]; // > default max_obj_size

        let (_dir, path) = write_synthetic_trace(&entries);
        let config = SimConfig::default();
        let result = simulate_segcache(&path, &config).unwrap();
        assert_eq!(result.skipped, 1);
        assert_eq!(result.misses, 0);
    }

    #[test]
    fn delete_operations() {
        let entries = vec![
            row(0, 1, 64, 1, Some(Op::Get as u8)),
            row(1, 1, 64, -1, Some(Op::Delete as u8)),
        ];

        let (_dir, path) = write_synthetic_trace(&entries);
        let config = SimConfig {
            cache_size: 4 * 1024 * 1024,
            segment_size: 1024 * 1024,
            hash_power: 8,
            ..Default::default()
        };

        let result = simulate_segcache(&path, &config).unwrap();
        assert_eq!(result.misses, 1);
        assert_eq!(result.deletes, 1);
        assert_eq!(result.hits, 0);
    }

    #[test]
    fn write_operations_dont_count_as_hits() {
        let entries = vec![
            row(0, 1, 64, 1, Some(Op::Set as u8)),
            row(1, 1, 64, -1, Some(Op::Get as u8)),
        ];

        let (_dir, path) = write_synthetic_trace(&entries);
        let config = SimConfig {
            cache_size: 4 * 1024 * 1024,
            segment_size: 1024 * 1024,
            hash_power: 8,
            ..Default::default()
        };

        let result = simulate_segcache(&path, &config).unwrap();
        assert_eq!(result.inserts, 1); // SET inserts
        assert_eq!(result.hits, 1); // GET hits
        assert_eq!(result.misses, 0);
    }

    /// The engines charge `obj_size` and ignore `key_size` and
    /// `value_size`: a trace gives the same results with the two columns as
    /// without them.
    #[test]
    fn size_columns_do_not_change_results() {
        use arrow::array::{
            ArrayRef, Int32Array, Int64Array, TimestampNanosecondArray, UInt32Array, UInt64Array,
            UInt8Array,
        };
        use arrow::datatypes::Schema;
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;

        // 3000 requests over 200 ids with sizes from 40 to 1039 bytes, mixed
        // ops, next accesses filled in.
        let mut x = 0x2545_F491_4F6C_DD1Du64;
        let mut rows: Vec<TraceEntry> = (0..3000)
            .map(|i| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let id = x % 200;
                let size = 40 + (id as u32 * 37) % 1000;
                let op = [Op::Get, Op::Get, Op::Set, Op::Delete][(x >> 20) as usize % 4];
                let mut e = row(i, id, size, -1, Some(op as u8));
                // Keys are half the object, so charging the value alone would
                // change the results.
                e.key_size = Some(size / 2);
                e.value_size = (op != Op::Get || i % 2 == 0).then(|| size - e.key_size.unwrap());
                e
            })
            .collect();
        for i in 0..rows.len() {
            rows[i].next_access_vtime = (i + 1..rows.len())
                .find(|&j| rows[j].obj_id == rows[i].obj_id)
                .map_or(-1, |j| j as i64);
        }
        let (dir, with) = write_synthetic_trace(&rows);

        // The same rows in the six columns of a file made before the size
        // columns existed.
        let without = dir.path().join("without.parquet");
        let schema = Arc::new(Schema::new(
            crate::trace::trace_schema().fields()[..6].to_vec(),
        ));
        let cols: Vec<ArrayRef> = vec![
            Arc::new(
                TimestampNanosecondArray::from(
                    rows.iter().map(|r| r.timestamp).collect::<Vec<_>>(),
                )
                .with_timezone("UTC"),
            ),
            Arc::new(UInt64Array::from(
                rows.iter().map(|r| r.obj_id).collect::<Vec<_>>(),
            )),
            Arc::new(UInt32Array::from(
                rows.iter().map(|r| r.obj_size).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.next_access_vtime).collect::<Vec<_>>(),
            )),
            Arc::new(UInt8Array::from(
                rows.iter().map(|r| r.op).collect::<Vec<_>>(),
            )),
            Arc::new(Int32Array::from(
                rows.iter().map(|r| r.ttl).collect::<Vec<_>>(),
            )),
        ];
        let batch = RecordBatch::try_new(schema.clone(), cols).unwrap();
        let mut w = parquet::arrow::ArrowWriter::try_new(
            std::fs::File::create(&without).unwrap(),
            schema,
            None,
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
        let read_back: Vec<TraceEntry> = crate::trace::TraceReader::open(&without)
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert!(read_back.iter().all(|r| r.value_size.is_none()));

        let key = |r: SimResult| {
            (
                r.total_requests,
                r.hits,
                r.misses,
                r.inserts,
                r.insert_failures,
                r.deletes,
                r.skipped,
            )
        };
        // Both engines are small enough that sizes matter: segcache evicts and
        // cuckoo refuses items past its 600-byte slots.
        //
        // Each engine uses a policy that gives the same result on every run.
        // segcache's default fifo ranks segments by creation time on a clock
        // with one-second resolution, so a run that crosses a second boundary
        // can evict in a different order. util ranks by live bytes; with 8
        // segments it reranks on every eviction, so its time-based rerank
        // never changes the order.
        let seg = SimConfig {
            cache_size: 128 * 1024,
            segment_size: 16 * 1024,
            eviction: SegcachePolicy::Util,
            ..Default::default()
        };
        let a = key(simulate_segcache(&with, &seg).unwrap());
        assert!(a.1 > 0 && a.2 > 0, "segcache: {a:?}");
        assert_eq!(a, key(simulate_segcache(&without, &seg).unwrap()));
        // cuckoo's default random policy picks a victim from an unseeded
        // generator. expire with no TTLs always picks the first candidate.
        let cuckoo = CuckooConfig {
            nitem: 1024,
            item_size: 600,
            eviction: CuckooPolicy::Expire,
            ..Default::default()
        };
        let a = key(simulate_cuckoo(&with, &cuckoo).unwrap());
        assert!(a.1 > 0 && a.2 > 0, "cuckoo: {a:?}");
        assert_eq!(a, key(simulate_cuckoo(&without, &cuckoo).unwrap()));
        for policy in [OraclePolicy::Belady, OraclePolicy::BeladySize] {
            let a = key(simulate_oracle(&with, 20_000, policy).unwrap());
            assert!(a.1 > 0 && a.2 > 0, "oracle: {a:?}");
            assert_eq!(a, key(simulate_oracle(&without, 20_000, policy).unwrap()));
        }
    }

    // -----------------------------------------------------------------------
    // Cuckoo-cache tests
    // -----------------------------------------------------------------------

    #[test]
    fn cuckoo_all_hits_after_warmup() {
        let entries: Vec<TraceEntry> = (0..2)
            .map(|i| row(i, 1, 8, if i == 0 { 1 } else { -1 }, None))
            .collect();

        let (_dir, path) = write_synthetic_trace(&entries);

        let config = CuckooConfig {
            nitem: 1024,
            item_size: 64,
            ..Default::default()
        };

        let result = simulate_cuckoo(&path, &config).unwrap();
        assert_eq!(result.total_requests, 2);
        assert_eq!(result.misses, 1);
        assert_eq!(result.hits, 1);
        assert!((result.hit_rate() - 0.5).abs() < 1e-9);
    }

    #[test]
    fn cuckoo_max_displace_defaults_to_2() {
        assert_eq!(CuckooConfig::default().max_displace, 2);
        assert_eq!(CUCKOO_DEFAULT_MAX_DISPLACE, 2);
    }

    /// `check_cuckoo_config` agrees with the cuckoo-cache builder, which
    /// panics where the check refuses, so a change of a limit in the crate
    /// in either direction fails here.
    #[test]
    fn the_cuckoo_check_agrees_with_the_builder() {
        let sizes = (0..=16).flat_map(|item_size| [(0, item_size), (1, item_size), (3, item_size)]);
        for (nitem, item_size) in sizes.chain([
            (usize::MAX, 7),
            (usize::MAX / 7 + 1, 7),
            (isize::MAX as usize / 7 + 1, 7),
        ]) {
            let built = std::panic::catch_unwind(|| {
                CuckooCache::builder()
                    .nitem(nitem)
                    .item_size(item_size)
                    .build();
            });
            assert_eq!(
                check_cuckoo_config(nitem, item_size).is_ok(),
                built.is_ok(),
                "{nitem} {item_size}"
            );
        }
        // The largest cache of 64-byte items below the bound. The builder
        // would try to allocate it, so only the check runs.
        assert!(check_cuckoo_config(isize::MAX as usize / 64, 64).is_ok());
    }

    #[test]
    fn cuckoo_refuses_a_configuration_the_builder_panics_on() {
        let (_dir, path) = write_synthetic_trace(&[row(0, 1, 8, -1, None)]);
        for (nitem, item_size, text) in [
            (1024, 0, "item size 0 is not above"),
            (1024, CUCKOO_ITEM_HEADER_SIZE, "item size 6 is not above"),
            (0, 64, "at least one item slot"),
            (usize::MAX, 64, "exceed the largest allocation"),
            (
                isize::MAX as usize / 64 + 1,
                64,
                "exceed the largest allocation",
            ),
        ] {
            let config = CuckooConfig {
                nitem,
                item_size,
                ..Default::default()
            };
            match simulate_cuckoo(&path, &config) {
                Err(Error::Io(e)) => {
                    assert_eq!(e.kind(), std::io::ErrorKind::InvalidInput);
                    assert!(e.to_string().contains(text), "{nitem} {item_size}: {e}");
                }
                other => panic!("{nitem} {item_size}: {other:?}"),
            }
        }
        // The smallest accepted item holds no object; the insert fails.
        let config = CuckooConfig {
            nitem: 1,
            item_size: CUCKOO_ITEM_HEADER_SIZE + 1,
            ..Default::default()
        };
        let r = simulate_cuckoo(&path, &config).unwrap();
        assert_eq!((r.misses, r.insert_failures), (1, 1));
    }

    #[test]
    fn cuckoo_oversized_objects_are_skipped() {
        let entries = vec![row(0, 1, 2_000_000, -1, None)];

        let (_dir, path) = write_synthetic_trace(&entries);
        let config = CuckooConfig::default();
        let result = simulate_cuckoo(&path, &config).unwrap();
        assert_eq!(result.skipped, 1);
        assert_eq!(result.misses, 0);
    }

    #[test]
    fn cuckoo_delete_operations() {
        let entries = vec![
            row(0, 1, 8, 1, Some(Op::Get as u8)),
            row(1, 1, 8, -1, Some(Op::Delete as u8)),
        ];

        let (_dir, path) = write_synthetic_trace(&entries);
        let config = CuckooConfig {
            nitem: 1024,
            item_size: 64,
            ..Default::default()
        };

        let result = simulate_cuckoo(&path, &config).unwrap();
        assert_eq!(result.misses, 1);
        assert_eq!(result.deletes, 1);
        assert_eq!(result.hits, 0);
    }

    #[test]
    fn cuckoo_write_operations_dont_count_as_hits() {
        let entries = vec![
            row(0, 1, 8, 1, Some(Op::Set as u8)),
            row(1, 1, 8, -1, Some(Op::Get as u8)),
        ];

        let (_dir, path) = write_synthetic_trace(&entries);
        let config = CuckooConfig {
            nitem: 1024,
            item_size: 64,
            ..Default::default()
        };

        let result = simulate_cuckoo(&path, &config).unwrap();
        assert_eq!(result.inserts, 1);
        assert_eq!(result.hits, 1);
        assert_eq!(result.misses, 0);
    }

    // -----------------------------------------------------------------------
    // Oracle tests
    // -----------------------------------------------------------------------

    /// One row per id with every next access at -1, as a CSV conversion leaves it.
    fn unannotated_rows(ids: &[u64], op: Option<Op>) -> Vec<TraceEntry> {
        ids.iter()
            .enumerate()
            .map(|(i, &id)| row(i as i64, id, 8, -1, op.map(|o| o as u8)))
            .collect()
    }

    #[test]
    fn oracle_refuses_unannotated_trace_with_read_hit() {
        let (_dir, path) = write_synthetic_trace(&unannotated_rows(&[1, 1], None));
        let err = simulate_oracle(&path, 100, OraclePolicy::Belady).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidFormat(m) if m.contains("cachesim annotate")),
            "{err:?}"
        );
    }

    #[test]
    fn oracle_refuses_unannotated_trace_of_repeated_writes() {
        // SETs never hit, so the read-hit count stays 0.
        let (_dir, path) = write_synthetic_trace(&unannotated_rows(&[1, 1], Some(Op::Set)));
        let err = simulate_oracle(&path, 100, OraclePolicy::Belady).unwrap_err();
        assert!(
            matches!(&err, Error::InvalidFormat(m) if m.contains("cachesim annotate")),
            "{err:?}"
        );
    }

    #[test]
    fn oracle_accepts_trace_without_reuse() {
        let (_dir, path) = write_synthetic_trace(&unannotated_rows(&[1, 2, 3], None));
        let r = simulate_oracle(&path, 100, OraclePolicy::Belady).unwrap();
        assert_eq!((r.hits, r.misses), (0, 3));
    }

    #[test]
    fn oracle_counts_next_access_on_a_skipped_row_as_annotated() {
        // The only non-negative value is on a size-0 row, which the
        // simulation skips; the later read of object 1 hits.
        let mut rows = unannotated_rows(&[1, 2, 1], None);
        rows[1].obj_size = 0;
        rows[1].next_access_vtime = 5;
        let (_dir, path) = write_synthetic_trace(&rows);
        let r = simulate_oracle(&path, 100, OraclePolicy::Belady).unwrap();
        assert_eq!((r.hits, r.skipped), (1, 1));
    }

    #[test]
    fn oracle_accepts_annotated_trace_with_reuse() {
        let mut rows = unannotated_rows(&[1, 1], Some(Op::Set));
        rows[0].next_access_vtime = 1;
        let (_dir, path) = write_synthetic_trace(&rows);
        assert!(simulate_oracle(&path, 100, OraclePolicy::Belady).is_ok());
    }

    #[test]
    fn belady_optimal_eviction() {
        // Three objects, cache fits two.  Access pattern:
        //   vtime 0: obj A (next=2)  → miss, insert
        //   vtime 1: obj B (next=3)  → miss, insert (cache full)
        //   vtime 2: obj C (next=-1) → miss, Belady evicts B (nav=3 > nav_A=2)
        //            but wait — A was accessed at vtime 0 with nav=2,
        //            meaning A's next access is at vtime 2, which is NOW.
        //   Let's redo: A(nav=4), B(nav=3). Insert C → evict A (nav=4 > 3).
        //   vtime 3: obj B → hit
        let entries = vec![
            row(0, 1, 50, 4, None), // far
            row(0, 2, 50, 3, None), // sooner
            row(0, 3, 50, -1, None),
            row(0, 2, 50, -1, None),
        ];

        let (_dir, path) = write_synthetic_trace(&entries);
        let result = simulate_oracle(&path, 100, OraclePolicy::Belady).unwrap();
        // Requests: miss(A), miss(B), miss(C)→evict A(nav=4), hit(B)
        assert_eq!(result.misses, 3);
        assert_eq!(result.hits, 1);
    }
}
