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
use segcache::Segcache;

use crate::oracle::{OracleCache, OraclePolicy};
use crate::trace::{Op, TraceReader};
use crate::{CuckooPolicy, Error, SegcachePolicy};

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Parameters for a simulation run.
#[derive(Debug, Clone)]
pub struct SimConfig {
    /// Total cache heap size in bytes.
    pub cache_size: usize,
    /// Segment size in bytes (segcache granularity).
    pub segment_size: i32,
    /// Hash table power – the table holds at most 2^`hash_power` objects.
    pub hash_power: u8,
    /// Eviction policy.
    pub eviction: SegcachePolicy,
    /// Default TTL applied when the trace entry has no TTL (seconds, 0 = no
    /// expiration).
    pub default_ttl: u32,
    /// Objects larger than this are skipped (bytes).
    pub max_obj_size: u32,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            cache_size: 64 * 1024 * 1024, // 64 MiB
            segment_size: 1024 * 1024,    // 1 MiB
            hash_power: 16,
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
            match cache.insert(&key, value, None, ttl) {
                Ok(()) => result.inserts += 1,
                Err(_) => result.insert_failures += 1,
            }
        } else {
            // Read / demand-fetch: lookup, insert on miss.
            if cache.get(&key).is_some() {
                result.hits += 1;
            } else {
                result.misses += 1;
                match cache.insert(&key, value, None, ttl) {
                    Ok(()) => result.inserts += 1,
                    Err(_) => result.insert_failures += 1,
                }
            }
        }
    }

    Ok(result)
}

// ---------------------------------------------------------------------------
// Cuckoo-cache simulation
// ---------------------------------------------------------------------------

/// Parameters for a cuckoo-cache simulation run.
#[derive(Debug, Clone)]
pub struct CuckooConfig {
    /// Number of item slots in the cache.
    pub nitem: usize,
    /// Fixed byte size per item slot (must accommodate key + value + metadata).
    pub item_size: usize,
    /// Maximum displacement chain depth before eviction.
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
            max_displace: 16,
            eviction: CuckooPolicy::Random,
            default_ttl: 0,
            max_ttl: 2_592_000, // 30 days
            max_obj_size: 1024 * 1024,
        }
    }
}

/// Run a cache simulation by replaying `trace_path` against cuckoo-cache.
pub fn simulate_cuckoo(
    trace_path: impl AsRef<Path>,
    config: &CuckooConfig,
) -> Result<SimResult, Error> {
    let reader = TraceReader::open(trace_path)?;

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
    fn all_hits_after_warmup() {
        // Access the same object twice – second access should be a hit.
        let entries: Vec<TraceEntry> = (0..2)
            .map(|i| TraceEntry {
                timestamp: i,
                obj_id: 1,
                obj_size: 64,
                next_access_vtime: if i == 0 { 1 } else { -1 },
                op: None,
                ttl: None,
            })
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
        let entries = vec![TraceEntry {
            timestamp: 0,
            obj_id: 1,
            obj_size: 2_000_000, // > default max_obj_size
            next_access_vtime: -1,
            op: None,
            ttl: None,
        }];

        let (_dir, path) = write_synthetic_trace(&entries);
        let config = SimConfig::default();
        let result = simulate_segcache(&path, &config).unwrap();
        assert_eq!(result.skipped, 1);
        assert_eq!(result.misses, 0);
    }

    #[test]
    fn delete_operations() {
        let entries = vec![
            TraceEntry {
                timestamp: 0,
                obj_id: 1,
                obj_size: 64,
                next_access_vtime: 1,
                op: Some(Op::Get as u8),
                ttl: None,
            },
            TraceEntry {
                timestamp: 1,
                obj_id: 1,
                obj_size: 64,
                next_access_vtime: -1,
                op: Some(Op::Delete as u8),
                ttl: None,
            },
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
            TraceEntry {
                timestamp: 0,
                obj_id: 1,
                obj_size: 64,
                next_access_vtime: 1,
                op: Some(Op::Set as u8),
                ttl: None,
            },
            TraceEntry {
                timestamp: 1,
                obj_id: 1,
                obj_size: 64,
                next_access_vtime: -1,
                op: Some(Op::Get as u8),
                ttl: None,
            },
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

    // -----------------------------------------------------------------------
    // Cuckoo-cache tests
    // -----------------------------------------------------------------------

    #[test]
    fn cuckoo_all_hits_after_warmup() {
        let entries: Vec<TraceEntry> = (0..2)
            .map(|i| TraceEntry {
                timestamp: i,
                obj_id: 1,
                obj_size: 8,
                next_access_vtime: if i == 0 { 1 } else { -1 },
                op: None,
                ttl: None,
            })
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
    fn cuckoo_oversized_objects_are_skipped() {
        let entries = vec![TraceEntry {
            timestamp: 0,
            obj_id: 1,
            obj_size: 2_000_000,
            next_access_vtime: -1,
            op: None,
            ttl: None,
        }];

        let (_dir, path) = write_synthetic_trace(&entries);
        let config = CuckooConfig::default();
        let result = simulate_cuckoo(&path, &config).unwrap();
        assert_eq!(result.skipped, 1);
        assert_eq!(result.misses, 0);
    }

    #[test]
    fn cuckoo_delete_operations() {
        let entries = vec![
            TraceEntry {
                timestamp: 0,
                obj_id: 1,
                obj_size: 8,
                next_access_vtime: 1,
                op: Some(Op::Get as u8),
                ttl: None,
            },
            TraceEntry {
                timestamp: 1,
                obj_id: 1,
                obj_size: 8,
                next_access_vtime: -1,
                op: Some(Op::Delete as u8),
                ttl: None,
            },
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
            TraceEntry {
                timestamp: 0,
                obj_id: 1,
                obj_size: 8,
                next_access_vtime: 1,
                op: Some(Op::Set as u8),
                ttl: None,
            },
            TraceEntry {
                timestamp: 1,
                obj_id: 1,
                obj_size: 8,
                next_access_vtime: -1,
                op: Some(Op::Get as u8),
                ttl: None,
            },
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
            .map(|(i, &id)| TraceEntry {
                timestamp: i as i64,
                obj_id: id,
                obj_size: 8,
                next_access_vtime: -1,
                op: op.map(|o| o as u8),
                ttl: None,
            })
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
            TraceEntry {
                timestamp: 0,
                obj_id: 1,
                obj_size: 50,
                next_access_vtime: 4, // far
                op: None,
                ttl: None,
            },
            TraceEntry {
                timestamp: 0,
                obj_id: 2,
                obj_size: 50,
                next_access_vtime: 3, // sooner
                op: None,
                ttl: None,
            },
            TraceEntry {
                timestamp: 0,
                obj_id: 3,
                obj_size: 50,
                next_access_vtime: -1,
                op: None,
                ttl: None,
            },
            TraceEntry {
                timestamp: 0,
                obj_id: 2,
                obj_size: 50,
                next_access_vtime: -1,
                op: None,
                ttl: None,
            },
        ];

        let (_dir, path) = write_synthetic_trace(&entries);
        let result = simulate_oracle(&path, 100, OraclePolicy::Belady).unwrap();
        // Requests: miss(A), miss(B), miss(C)→evict A(nav=4), hit(B)
        assert_eq!(result.misses, 3);
        assert_eq!(result.hits, 1);
    }
}
