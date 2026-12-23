//! Local cache tiers of one serving-engine instance: vLLM's GPU prefix cache
//! and LMCache's local CPU and disk backends, as specified in
//! `docs/design/local-tiers.md` ("Configuration", "State", "Tier
//! operations" and "Steps for one request").
//!
//! [`LocalTiers::serve`] runs steps 2 to 8 of that document for one request
//! on one instance and returns the chunks that reach the remote store
//! ([`Served`]). The remote ([`Remote`], the set of chunk ids ever stored) is
//! shared by all instances and passed in. [`Cluster`] holds the instances,
//! their remote and a [`Router`], and runs all of
//! steps 1 to 8. File I/O is in [`crate::filter`].
//!
//! The model covers dense and MLA models only; hybrid geometry is refused
//! ([`TierCapacities::from_config`]).
//!
//! Tier lists are least recent first throughout: [`LruTier::ids`] and
//! [`GpuTier::ids`] return the entry that is evicted next as element 0.

use std::collections::{HashMap, HashSet};

use crate::router::Router;
use crate::{Error, Geometry, Request};

/// LMCache's default CPU capacity per worker, `max_local_cpu_size = 5.0` GiB.
pub const DEFAULT_CPU_BYTES: u64 = 5 << 30;

/// LMCache's default disk capacity per worker, `max_local_disk_size = 0.0`
/// (off).
pub const DEFAULT_DISK_BYTES: u64 = 0;

fn refuse(msg: String) -> Error {
    Error::Tiers(msg)
}

// ---------------------------------------------------------------------------
// LRU chunk tier
// ---------------------------------------------------------------------------

const NIL: usize = usize::MAX;

#[derive(Debug, Clone)]
struct Node {
    id: u64,
    prev: usize,
    next: usize,
    /// In the pin set: not evictable until `unpin_all`.
    pinned: bool,
    /// On the parked list rather than the main list (see [`LruTier`]).
    parked: bool,
}

/// Ends of a doubly linked list of node indices; `head` is least recent.
#[derive(Debug, Clone, Copy)]
struct Ends {
    head: usize,
    tail: usize,
}

impl Ends {
    const EMPTY: Self = Self {
        head: NIL,
        tail: NIL,
    };
}

/// What [`LruTier::insert`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Insert {
    /// The tier already held the chunk; its position is unchanged.
    Held,
    /// The chunk was appended at the most-recent end, after evicting the
    /// least recent evictable entry if the tier was full.
    Added,
    /// Not inserted: the tier is full and every entry is pinned, or the tier
    /// has capacity 0.
    Declined,
}

/// An LRU tier of chunk ids with LMCache's insert rule: inserting a chunk
/// the tier already holds leaves it where it is (answers 2 and 3 of the
/// design document).
///
/// A pin set (`pin`, `unpin_all`) makes its
/// ids unevictable, including ids inserted after they were pinned. Eviction
/// takes the least recent entry that is not pinned; an insert into a full
/// tier with no such entry is declined.
///
/// A tier with capacity 0 is off: it holds nothing, touches do nothing and
/// inserts are declined.
///
/// Every operation is O(1) amortized: a hash map from id to a node of an
/// intrusive list. A pinned entry that eviction passes over is moved to a
/// second ("parked") list, so the next eviction does not scan it again; the
/// parked entries were the least recent when parked and stay ahead of the
/// main list, so `unpin_all` puts the parked list back in
/// front of the main list unchanged. Its cost is proportional to the largest
/// pin set the tier has had.
#[derive(Debug, Clone)]
pub struct LruTier {
    capacity: usize,
    nodes: Vec<Node>,
    free: Vec<usize>,
    index: HashMap<u64, usize>,
    main: Ends,
    parked: Ends,
    pins: HashSet<u64>,
}

impl LruTier {
    /// An empty tier holding at most `capacity` chunks; 0 is off.
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            nodes: Vec::new(),
            free: Vec::new(),
            index: HashMap::new(),
            main: Ends::EMPTY,
            parked: Ends::EMPTY,
            pins: HashSet::new(),
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.index.is_empty()
    }

    pub fn contains(&self, id: u64) -> bool {
        self.index.contains_key(&id)
    }

    /// Length of the longest prefix of `chunks` the tier holds.
    pub fn prefix_len(&self, chunks: &[u64]) -> usize {
        chunks.iter().take_while(|&&id| self.contains(id)).count()
    }

    /// Move `id` to the most-recent end. Returns whether the tier holds it.
    pub(crate) fn touch(&mut self, id: u64) -> bool {
        let Some(&i) = self.index.get(&id) else {
            return false;
        };
        self.unlink(i);
        self.nodes[i].parked = false;
        self.push_back(i);
        true
    }

    /// Touch `chunks` from last to first, so `chunks[0]` ends most recent.
    pub(crate) fn touch_rev(&mut self, chunks: &[u64]) {
        for &id in chunks.iter().rev() {
            self.touch(id);
        }
    }

    /// Insert `id` if absent; see [`Insert`].
    pub(crate) fn insert(&mut self, id: u64) -> Insert {
        if self.capacity == 0 {
            return Insert::Declined;
        }
        if self.contains(id) {
            return Insert::Held;
        }
        while self.len() >= self.capacity {
            if self.evict().is_none() {
                return Insert::Declined;
            }
        }
        let node = Node {
            id,
            prev: NIL,
            next: NIL,
            pinned: self.pins.contains(&id),
            parked: false,
        };
        let i = match self.free.pop() {
            Some(i) => {
                self.nodes[i] = node;
                i
            }
            None => {
                self.nodes.push(node);
                self.nodes.len() - 1
            }
        };
        self.index.insert(id, i);
        self.push_back(i);
        Insert::Added
    }

    /// Remove `id`. Returns whether the tier held it.
    pub(crate) fn remove(&mut self, id: u64) -> bool {
        let Some(i) = self.index.remove(&id) else {
            return false;
        };
        self.unlink(i);
        self.free.push(i);
        true
    }

    /// Evict the least recent entry that is not pinned, and return it.
    /// `None` when every entry is pinned or the tier is empty.
    pub(crate) fn evict(&mut self) -> Option<u64> {
        loop {
            let i = self.main.head;
            if i == NIL {
                return None;
            }
            if self.nodes[i].pinned {
                self.unlink(i);
                self.nodes[i].parked = true;
                self.push_back(i);
                continue;
            }
            let id = self.nodes[i].id;
            self.remove(id);
            return Some(id);
        }
    }

    /// Add `id` to the pin set. It is not evictable until
    /// `unpin_all`, whether the tier holds it now or
    /// inserts it later.
    pub(crate) fn pin(&mut self, id: u64) {
        if self.pins.insert(id) {
            if let Some(&i) = self.index.get(&id) {
                self.nodes[i].pinned = true;
            }
        }
    }

    #[cfg(test)]
    fn is_pinned(&self, id: u64) -> bool {
        self.pins.contains(&id)
    }

    /// Empty the pin set. Recency order is unchanged.
    pub(crate) fn unpin_all(&mut self) {
        for id in self.pins.drain() {
            if let Some(&i) = self.index.get(&id) {
                self.nodes[i].pinned = false;
            }
        }
        let mut i = self.parked.head;
        while i != NIL {
            self.nodes[i].parked = false;
            i = self.nodes[i].next;
        }
        if self.parked.head != NIL {
            let Ends { head, tail } = self.parked;
            self.nodes[tail].next = self.main.head;
            if self.main.head == NIL {
                self.main.tail = tail;
            } else {
                self.nodes[self.main.head].prev = tail;
            }
            self.main.head = head;
            self.parked = Ends::EMPTY;
        }
    }

    /// The held ids, least recent first.
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.walk(self.parked.head).chain(self.walk(self.main.head))
    }

    /// The held ids, least recent first.
    pub fn ids(&self) -> Vec<u64> {
        self.iter().collect()
    }

    fn walk(&self, head: usize) -> impl Iterator<Item = u64> + '_ {
        std::iter::successors((head != NIL).then_some(head), move |&i| {
            let n = self.nodes[i].next;
            (n != NIL).then_some(n)
        })
        .map(move |i| self.nodes[i].id)
    }

    fn list(&mut self, parked: bool) -> &mut Ends {
        if parked {
            &mut self.parked
        } else {
            &mut self.main
        }
    }

    /// Unlink node `i` from the list its `parked` flag names.
    fn unlink(&mut self, i: usize) {
        let Node {
            prev, next, parked, ..
        } = self.nodes[i];
        if prev == NIL {
            self.list(parked).head = next;
        } else {
            self.nodes[prev].next = next;
        }
        if next == NIL {
            self.list(parked).tail = prev;
        } else {
            self.nodes[next].prev = prev;
        }
        self.nodes[i].prev = NIL;
        self.nodes[i].next = NIL;
    }

    /// Append node `i` to the tail (most-recent end) of the list its
    /// `parked` flag names.
    fn push_back(&mut self, i: usize) {
        let parked = self.nodes[i].parked;
        let tail = self.list(parked).tail;
        self.nodes[i].prev = tail;
        self.nodes[i].next = NIL;
        if tail == NIL {
            self.list(parked).head = i;
        } else {
            self.nodes[tail].next = i;
        }
        self.list(parked).tail = i;
    }
}

// ---------------------------------------------------------------------------
// GPU tier
// ---------------------------------------------------------------------------

/// vLLM's GPU prefix cache, in whole chunks (approximation A3 of the design
/// document). A capacity of 0 is off: it holds nothing and
/// `update` does nothing.
#[derive(Debug, Clone)]
pub struct GpuTier {
    lru: LruTier,
}

impl GpuTier {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            lru: LruTier::new(capacity),
        }
    }

    pub fn capacity(&self) -> usize {
        self.lru.capacity()
    }

    pub fn len(&self) -> usize {
        self.lru.len()
    }

    pub fn is_empty(&self) -> bool {
        self.lru.is_empty()
    }

    pub fn contains(&self, id: u64) -> bool {
        self.lru.contains(id)
    }

    /// Length of the longest prefix of `chunks` the tier holds.
    pub fn prefix_len(&self, chunks: &[u64]) -> usize {
        self.lru.prefix_len(chunks)
    }

    /// Step 7: remove `chunks` where present, evict least recent entries
    /// until `chunks.len()` slots are free, then append `chunks` last to
    /// first, so `chunks[0]` is most recent and the last chunk is the first
    /// of them to be evicted (vLLM frees a request's blocks tail first).
    ///
    /// Refuses more chunks than the capacity, leaving the tier unchanged.
    /// `chunks` should hold distinct ids; a repeated id ends at the position
    /// of its first occurrence.
    pub(crate) fn update(&mut self, chunks: &[u64]) -> Result<(), Error> {
        let cap = self.capacity();
        if cap == 0 {
            return Ok(());
        }
        if chunks.len() > cap {
            return Err(refuse(format!(
                "{} chunks do not fit a GPU tier of {cap} chunks",
                chunks.len()
            )));
        }
        for &id in chunks {
            self.lru.remove(id);
        }
        while cap - self.lru.len() < chunks.len() {
            self.lru.evict();
        }
        for &id in chunks.iter().rev() {
            if !self.lru.touch(id) {
                self.lru.insert(id);
            }
        }
        Ok(())
    }

    /// The held ids, least recent first.
    pub fn iter(&self) -> impl Iterator<Item = u64> + '_ {
        self.lru.iter()
    }

    /// The held ids, least recent first.
    pub fn ids(&self) -> Vec<u64> {
        self.lru.ids()
    }
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Local-tier capacities as a deployment gives them ("Configuration" in the
/// design document).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierConfig {
    /// GPU prefix-cache capacity per instance, in tokens; 0 is off. vLLM's
    /// value is `num_gpu_blocks × block_size`.
    pub gpu_capacity_tokens: u64,
    /// LMCache CPU capacity per worker, in bytes ([`DEFAULT_CPU_BYTES`]).
    pub cpu_bytes: u64,
    /// LMCache disk capacity per worker, in bytes ([`DEFAULT_DISK_BYTES`]).
    pub disk_bytes: u64,
}

/// Tier capacities in chunks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TierCapacities {
    pub gpu_chunks: usize,
    pub cpu_chunks: usize,
    pub disk_chunks: usize,
}

impl TierCapacities {
    /// Convert a [`TierConfig`] to chunks: `gpu_capacity_tokens /
    /// chunk_tokens`, and the byte capacities divided by one rank's chunk
    /// size (`chunk_tokens` times [`Sharding::kv_per_token`](crate::Sharding::kv_per_token)),
    /// rounded down. One rank's tier stands for the instance; for MLA only
    /// the first rank stores, at full size.
    ///
    /// Refuses hybrid geometry (a model with recurrent state), a
    /// `chunk_tokens` of 0, a geometry whose chunk size is 0 bytes, and a
    /// capacity that is not 0 but holds less than one chunk.
    pub fn from_config(
        config: &TierConfig,
        geometry: &Geometry,
        chunk_tokens: u32,
    ) -> Result<Self, Error> {
        if geometry.sizes.state_bytes_per_sequence > 0 {
            return Err(refuse(format!(
                "hybrid geometry ({} recurrent-state bytes per sequence) is not supported: \
                 the local-tier model covers LMCache's in-process connector, which hybrid \
                 models do not use",
                geometry.sizes.state_bytes_per_sequence
            )));
        }
        if chunk_tokens == 0 {
            return Err(refuse("chunk_tokens is 0".into()));
        }
        let sharding = geometry.sharding()?;
        let chunk_bytes = sharding
            .kv_per_token
            .checked_mul(u64::from(chunk_tokens))
            .ok_or_else(|| refuse("the chunk size in bytes overflows u64".into()))?;
        if chunk_bytes == 0 {
            return Err(refuse(
                "the geometry's chunk size is 0 bytes (0 KV bytes per token)".into(),
            ));
        }
        let chunks = |name: &str, capacity: u64, chunk: u64, unit: &str| {
            if capacity > 0 && capacity < chunk {
                return Err(refuse(format!(
                    "{name} {capacity} is less than one chunk ({chunk} {unit}); use 0 to turn \
                     the tier off"
                )));
            }
            Ok(usize::try_from(capacity / chunk).unwrap_or(usize::MAX))
        };
        Ok(Self {
            gpu_chunks: chunks(
                "gpu_capacity_tokens",
                config.gpu_capacity_tokens,
                u64::from(chunk_tokens),
                "tokens",
            )?,
            cpu_chunks: chunks("cpu_bytes", config.cpu_bytes, chunk_bytes, "bytes")?,
            disk_chunks: chunks("disk_bytes", config.disk_bytes, chunk_bytes, "bytes")?,
        })
    }
}

// ---------------------------------------------------------------------------
// One instance
// ---------------------------------------------------------------------------

/// What the local tiers did with one request (step 8 of the design
/// document, plus the intermediate prefix lengths).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Served {
    /// The chunks after the local hit, `c[L..n)`: the part of the prompt
    /// the remote store is asked about.
    pub chunks: Vec<u64>,
    /// `L = Lc + Ld`: chunks served by the CPU and disk tiers.
    pub local_chunks: usize,
    /// `g = max(0, G - L)`: chunks at the start of [`chunks`](Self::chunks)
    /// the GPU holds, which the engine does not load from the remote.
    pub gpu_skip_chunks: usize,
    /// `G`: the GPU tier's prefix hit, capped at `floor((input_tokens - 1)
    /// / chunk_tokens)` and at the request's chunk count.
    pub gpu_prefix: usize,
    /// `Lc`: the CPU tier's prefix hit.
    pub cpu_prefix: usize,
    /// `r`: the remote's prefix hit on [`chunks`](Self::chunks), with the
    /// remote unbounded (every chunk ever stored).
    pub remote_prefix: usize,
    /// Chunks step 5 loaded into the CPU tier: `c[max(Lc, G)..L + r)` when
    /// `L + r > G`, otherwise none.
    pub loads: usize,
    /// Chunks step 6 stored: `c[L + r..n)`.
    pub stores: usize,
}

impl Served {
    /// Whether this request's step-5 load or step-6 store has more chunks
    /// than a CPU tier of `cpu_chunks` holds (approximation A6 of the design
    /// document). Always false for a CPU tier that is off (0 chunks).
    pub fn exceeds_cpu(&self, cpu_chunks: usize) -> bool {
        cpu_chunks > 0 && (self.loads > cpu_chunks || self.stores > cpu_chunks)
    }
}

/// The remote store as the filter models it: the set of chunk ids ever
/// stored, by any instance (an unbounded remote, approximation A5). All
/// instances of a [`Cluster`] share one.
#[derive(Debug, Clone, Default)]
pub struct Remote {
    stored: HashSet<u64>,
}

impl Remote {
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether `id` has been stored.
    pub fn contains(&self, id: u64) -> bool {
        self.stored.contains(&id)
    }

    /// Chunks stored.
    pub fn len(&self) -> usize {
        self.stored.len()
    }

    pub fn is_empty(&self) -> bool {
        self.stored.is_empty()
    }

    /// Length of the longest prefix of `chunks` that has been stored.
    pub fn prefix_len(&self, chunks: &[u64]) -> usize {
        chunks.iter().take_while(|id| self.contains(**id)).count()
    }

    fn insert(&mut self, id: u64) {
        self.stored.insert(id);
    }
}

/// Refuse a request that is already filtered (its `chunks` is a suffix of
/// the prompt) or whose `chunks` holds an id twice. `seen` is scratch.
fn check_request(req: &Request, seen: &mut HashSet<u64>) -> Result<(), Error> {
    if req.has_tier_fields() {
        return Err(refuse(format!(
            "request {} (timestamp {}) has a nonzero local_chunks, gpu_skip_chunks or \
             instance: it is already filtered",
            req.req_id, req.timestamp
        )));
    }
    seen.clear();
    for &id in &req.chunks {
        if !seen.insert(id) {
            return Err(refuse(format!(
                "request {} (timestamp {}) holds chunk id {id} twice",
                req.req_id, req.timestamp
            )));
        }
    }
    Ok(())
}

/// The local tiers of one engine instance. The remote it stores to is a
/// [`Remote`] passed to [`serve`](Self::serve), so that instances can share
/// one.
#[derive(Debug, Clone)]
pub struct LocalTiers {
    chunk_tokens: u32,
    gpu: GpuTier,
    cpu: LruTier,
    disk: LruTier,
    /// Scratch set for the repeated-id check.
    seen: HashSet<u64>,
}

impl LocalTiers {
    /// Empty tiers with `capacities`, for a trace with `chunk_tokens`-token
    /// chunks whose longest request has `max_chunks` chunks.
    ///
    /// Refuses a `chunk_tokens` of 0 and, when the GPU tier is on, a GPU
    /// capacity below `max_chunks` (vLLM cannot run a request whose prompt
    /// does not fit its KV cache).
    pub fn new(
        capacities: TierCapacities,
        chunk_tokens: u32,
        max_chunks: usize,
    ) -> Result<Self, Error> {
        if chunk_tokens == 0 {
            return Err(refuse("chunk_tokens is 0".into()));
        }
        let gpu = capacities.gpu_chunks;
        if gpu > 0 && gpu < max_chunks {
            return Err(refuse(format!(
                "the GPU tier holds {gpu} chunks, fewer than the trace's max_chunks \
                 ({max_chunks}): vLLM cannot run a prompt that does not fit its KV cache"
            )));
        }
        Ok(Self {
            chunk_tokens,
            gpu: GpuTier::new(gpu),
            cpu: LruTier::new(capacities.cpu_chunks),
            disk: LruTier::new(capacities.disk_chunks),
            seen: HashSet::new(),
        })
    }

    pub fn chunk_tokens(&self) -> u32 {
        self.chunk_tokens
    }

    pub fn gpu(&self) -> &GpuTier {
        &self.gpu
    }

    pub fn cpu(&self) -> &LruTier {
        &self.cpu
    }

    pub fn disk(&self) -> &LruTier {
        &self.disk
    }

    /// Steps 2 to 8 of the design document for one request routed to this
    /// instance, with `remote` as the remote store.
    ///
    /// Refuses, with the tiers and `remote` unchanged, a request with a
    /// nonzero `local_chunks`, `gpu_skip_chunks` or `instance` (it is
    /// already filtered), a request whose `chunks` holds an id twice and,
    /// when the GPU tier is on, a request with more chunks than the GPU tier
    /// holds.
    pub fn serve(&mut self, req: &Request, remote: &mut Remote) -> Result<Served, Error> {
        check_request(req, &mut self.seen)?;
        self.serve_distinct(req, remote)
    }

    /// [`serve`](Self::serve) for a request already checked to hold
    /// distinct ids.
    fn serve_distinct(&mut self, req: &Request, remote: &mut Remote) -> Result<Served, Error> {
        let c = &req.chunks[..];
        let n = c.len();
        let gpu_cap = self.gpu.capacity();
        if gpu_cap > 0 && n > gpu_cap {
            return Err(refuse(format!(
                "request {} (timestamp {}) has {n} chunks, more than the GPU tier's {gpu_cap}",
                req.req_id, req.timestamp
            )));
        }

        // Step 2: GPU lookup, capped so that at least one prompt token is
        // computed.
        let cap = u64::from(req.input_tokens).saturating_sub(1) / u64::from(self.chunk_tokens);
        let g_prefix = self
            .gpu
            .prefix_len(c)
            .min(usize::try_from(cap).unwrap_or(usize::MAX));

        // Step 3: LMCache's local lookup. The disk tier starts where the
        // CPU tier's hit ends.
        let lc = self.cpu.prefix_len(c);
        let ld = self.disk.prefix_len(&c[lc..]);
        let l = lc + ld;
        self.cpu.touch_rev(&c[..lc]);
        self.disk.touch_rev(&c[lc..l]);

        // Step 4: the remote's prefix hit after the local one.
        let r = remote.prefix_len(&c[l..]);

        // Step 5: loads into the CPU tier, with the CPU hits pinned.
        let mut loads = 0;
        if l + r > g_prefix {
            loads = l + r - lc.max(g_prefix);
            for &id in &c[..lc] {
                self.cpu.pin(id);
            }
            for (j, &id) in c.iter().enumerate().take(l + r).skip(lc.max(g_prefix)) {
                if j < l {
                    self.disk.touch(id);
                }
                self.cpu.insert(id);
            }
            self.cpu.unpin_all();
        }

        // Step 6: stores, write-through to CPU, disk and the remote.
        for &id in &c[l + r..] {
            self.cpu.insert(id);
            if !self.disk.touch(id) {
                self.disk.insert(id);
            }
            remote.insert(id);
        }

        // Step 7: GPU update.
        self.gpu.update(c)?;

        // Step 8.
        Ok(Served {
            chunks: c[l..].to_vec(),
            local_chunks: l,
            gpu_skip_chunks: g_prefix.saturating_sub(l),
            gpu_prefix: g_prefix,
            cpu_prefix: lc,
            remote_prefix: r,
            loads,
            stores: n - l - r,
        })
    }
}

// ---------------------------------------------------------------------------
// Instances sharing a remote
// ---------------------------------------------------------------------------

/// Engine instances with their own local tiers, one shared [`Remote`] and a
/// [`Router`]: steps 1 to 8 of the design document.
#[derive(Debug, Clone)]
pub struct Cluster {
    router: Router,
    instances: Vec<LocalTiers>,
    remote: Remote,
    /// Scratch set for the repeated-id check.
    seen: HashSet<u64>,
}

impl Cluster {
    /// [`Router::instances`] instances, each with empty tiers of
    /// `capacities`, and an empty remote. Refuses what [`LocalTiers::new`]
    /// refuses.
    pub fn new(
        router: Router,
        capacities: TierCapacities,
        chunk_tokens: u32,
        max_chunks: usize,
    ) -> Result<Self, Error> {
        let tiers = LocalTiers::new(capacities, chunk_tokens, max_chunks)?;
        Ok(Self {
            instances: vec![tiers; router.instances() as usize],
            router,
            remote: Remote::new(),
            seen: HashSet::new(),
        })
    }

    pub fn router(&self) -> &Router {
        &self.router
    }

    /// Instance `k`'s tiers. Panics if `k` is not below the instance count.
    pub fn instance(&self, k: u32) -> &LocalTiers {
        &self.instances[k as usize]
    }

    pub fn remote(&self) -> &Remote {
        &self.remote
    }

    /// Route `req` (step 1), then serve it on the chosen instance (steps 2
    /// to 8). Returns the instance and what its tiers did.
    ///
    /// Refuses a request that is already filtered or whose `chunks` holds an
    /// id twice before routing it, so the router, the tiers and the remote are unchanged; and what
    /// [`LocalTiers::serve`] refuses.
    pub fn serve(&mut self, req: &Request) -> Result<(u32, Served), Error> {
        check_request(req, &mut self.seen)?;
        let k = self.router.route(req)?;
        let served = self.instances[k as usize].serve_distinct(req, &mut self.remote)?;
        Ok((k, served))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::router::RouterKind;
    use crate::ModelSizes;

    // -- LRU tier ----------------------------------------------------------

    #[test]
    fn insert_if_absent_does_not_refresh() {
        let mut t = LruTier::new(3);
        assert_eq!(t.insert(1), Insert::Added);
        assert_eq!(t.insert(2), Insert::Added);
        assert_eq!(t.insert(1), Insert::Held);
        assert_eq!(t.ids(), [1, 2]);
        assert_eq!(t.insert(3), Insert::Added);
        assert_eq!(t.insert(4), Insert::Added);
        assert_eq!(t.ids(), [2, 3, 4]);
    }

    #[test]
    fn touch_and_reverse_touch() {
        let mut t = LruTier::new(4);
        for id in [1, 2, 3, 4] {
            t.insert(id);
        }
        assert!(t.touch(2));
        assert_eq!(t.ids(), [1, 3, 4, 2]);
        assert!(!t.touch(9));
        t.touch_rev(&[3, 1]);
        assert_eq!(t.ids(), [4, 2, 1, 3]);
    }

    #[test]
    fn eviction_skips_pinned_and_declines_when_all_pinned() {
        let mut t = LruTier::new(3);
        for id in [1, 2, 3] {
            t.insert(id);
        }
        t.pin(1);
        t.pin(3);
        assert_eq!(t.insert(4), Insert::Added);
        assert_eq!(t.ids(), [1, 3, 4]);
        // 5 is pinned before it is inserted.
        t.pin(5);
        assert_eq!(t.insert(5), Insert::Added);
        assert_eq!(t.ids(), [1, 3, 5]);
        assert_eq!(t.insert(6), Insert::Declined);
        assert_eq!(t.ids(), [1, 3, 5]);
        t.unpin_all();
        assert!(!t.is_pinned(1));
        assert_eq!(t.insert(6), Insert::Added);
        assert_eq!(t.ids(), [3, 5, 6]);
    }

    /// A capacity below one chunk is refused, not rounded to an off tier.
    #[test]
    fn capacity_below_one_chunk_is_refused() {
        // 2 ranks of 5 KV bytes per token: 1280 bytes per 256-token chunk.
        let mut g = crate::Geometry::new(ModelSizes::explicit(10, 0));
        g.tp = 2;
        let of = |gpu, cpu, disk| {
            let config = TierConfig {
                gpu_capacity_tokens: gpu,
                cpu_bytes: cpu,
                disk_bytes: disk,
            };
            TierCapacities::from_config(&config, &g, 256)
                .map(|c| (c.gpu_chunks, c.cpu_chunks, c.disk_chunks))
                .map_err(|e| e.to_string())
        };
        assert_eq!(of(0, 0, 0), Ok((0, 0, 0)));
        assert_eq!(of(256, 1280, 2559), Ok((1, 1, 1)));
        for (got, want) in [
            (
                of(255, 0, 0),
                "gpu_capacity_tokens 255 is less than one chunk (256 tokens)",
            ),
            (
                of(0, 1279, 0),
                "cpu_bytes 1279 is less than one chunk (1280 bytes)",
            ),
            (
                of(0, 0, 1),
                "disk_bytes 1 is less than one chunk (1280 bytes)",
            ),
        ] {
            let err = got.unwrap_err();
            assert!(err.contains(want), "{err}");
        }
    }

    /// A filtered request's `chunks` is a suffix, so it cannot be served as
    /// a whole prompt.
    #[test]
    fn a_filtered_request_is_refused() {
        let capacities = TierCapacities {
            gpu_chunks: 0,
            cpu_chunks: 2,
            disk_chunks: 0,
        };
        let mut req = Request::new(0, 0, 1024, 1, vec![3, 4]);
        req.local_chunks = 2;
        let mut tiers = LocalTiers::new(capacities, 256, 2).unwrap();
        let mut remote = Remote::new();
        let err = tiers.serve(&req, &mut remote).unwrap_err().to_string();
        assert!(err.contains("already filtered"), "{err}");
        assert!(tiers.cpu().is_empty() && !remote.contains(3));
        let router = Router::new(RouterKind::RoundRobin, 1, 0).unwrap();
        let mut cluster = Cluster::new(router, capacities, 256, 2).unwrap();
        assert!(cluster.serve(&req).is_err());
    }

    #[test]
    fn capacity_zero_is_off() {
        let mut t = LruTier::new(0);
        assert_eq!(t.insert(1), Insert::Declined);
        assert!(!t.touch(1));
        assert!(!t.contains(1));
        assert_eq!(t.prefix_len(&[1]), 0);
        assert_eq!(t.evict(), None);
        assert!(t.is_empty());
    }

    #[test]
    fn gpu_update_appends_in_reverse() {
        let mut g = GpuTier::new(4);
        g.update(&[1, 2, 3]).unwrap();
        assert_eq!(g.ids(), [3, 2, 1]);
        g.update(&[4, 5]).unwrap();
        assert_eq!(g.ids(), [2, 1, 5, 4]);
        g.update(&[1, 2, 3, 6]).unwrap();
        assert_eq!(g.ids(), [6, 3, 2, 1]);
        assert_eq!(g.prefix_len(&[1, 2, 9]), 2);
        assert!(matches!(g.update(&[1, 2, 3, 4, 5]), Err(Error::Tiers(_))));
        assert_eq!(g.ids(), [6, 3, 2, 1]);
        let mut off = GpuTier::new(0);
        off.update(&[1, 2]).unwrap();
        assert!(off.is_empty());
    }

    /// xorshift64*, for the randomized tests.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_f491_4f6c_dd1d)
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// The tier rules on a Vec, least recent first, scanned linearly.
    struct RefTier {
        cap: usize,
        v: Vec<u64>,
        pins: HashSet<u64>,
    }

    impl RefTier {
        fn insert(&mut self, id: u64) -> Insert {
            if self.cap == 0 {
                return Insert::Declined;
            }
            if self.v.contains(&id) {
                return Insert::Held;
            }
            if self.v.len() >= self.cap && self.evict().is_none() {
                return Insert::Declined;
            }
            self.v.push(id);
            Insert::Added
        }

        fn evict(&mut self) -> Option<u64> {
            let i = self.v.iter().position(|x| !self.pins.contains(x))?;
            Some(self.v.remove(i))
        }

        fn touch(&mut self, id: u64) -> bool {
            match self.v.iter().position(|&x| x == id) {
                Some(i) => {
                    self.v.remove(i);
                    self.v.push(id);
                    true
                }
                None => false,
            }
        }

        fn remove(&mut self, id: u64) -> bool {
            match self.v.iter().position(|&x| x == id) {
                Some(i) => {
                    self.v.remove(i);
                    true
                }
                None => false,
            }
        }

        fn prefix_len(&self, chunks: &[u64]) -> usize {
            chunks.iter().take_while(|x| self.v.contains(x)).count()
        }
    }

    /// 40,000 random operations on tiers of capacity 0 to 7 over 16 ids,
    /// checked against [`RefTier`] after every operation.
    #[test]
    fn lru_tier_matches_reference() {
        let mut rng = Rng(0x5eed_1234_abcd_0001);
        let mut ops = 0;
        for round in 0..400 {
            let cap = round % 8;
            let mut t = LruTier::new(cap);
            let mut r = RefTier {
                cap,
                v: Vec::new(),
                pins: HashSet::new(),
            };
            for _ in 0..100 {
                let id = rng.below(16);
                match rng.below(20) {
                    0..=7 => assert_eq!(t.insert(id), r.insert(id)),
                    8..=10 => assert_eq!(t.touch(id), r.touch(id)),
                    11 => {
                        let ids: Vec<u64> = (0..rng.below(5)).map(|_| rng.below(16)).collect();
                        t.touch_rev(&ids);
                        for &x in ids.iter().rev() {
                            r.touch(x);
                        }
                    }
                    12..=13 => {
                        t.pin(id);
                        r.pins.insert(id);
                    }
                    14 => {
                        t.unpin_all();
                        r.pins.clear();
                    }
                    15 => assert_eq!(t.remove(id), r.remove(id)),
                    16 => assert_eq!(t.evict(), r.evict()),
                    _ => {
                        let ids: Vec<u64> = (0..rng.below(6)).map(|_| rng.below(16)).collect();
                        assert_eq!(t.prefix_len(&ids), r.prefix_len(&ids));
                    }
                }
                ops += 1;
                assert_eq!(t.ids(), r.v, "round {round}");
                assert_eq!(t.len(), r.v.len());
                for x in 0..16 {
                    assert_eq!(t.contains(x), r.v.contains(&x));
                    assert_eq!(t.is_pinned(x), r.pins.contains(&x));
                }
            }
        }
        assert!(ops >= 10_000);
    }

    /// 10,000 random GPU updates checked against the rule on a Vec.
    #[test]
    fn gpu_tier_matches_reference() {
        let mut rng = Rng(0x0dd5_eed5_0000_0002);
        for round in 0..100 {
            let cap = 1 + round % 6;
            let mut g = GpuTier::new(cap);
            let mut v: Vec<u64> = Vec::new();
            for _ in 0..100 {
                let mut chunks: Vec<u64> = Vec::new();
                for _ in 0..rng.below(cap as u64 + 1) {
                    let id = rng.below(12);
                    if !chunks.contains(&id) {
                        chunks.push(id);
                    }
                }
                assert_eq!(g.prefix_len(&chunks), {
                    chunks.iter().take_while(|x| v.contains(x)).count()
                });
                g.update(&chunks).unwrap();
                v.retain(|x| !chunks.contains(x));
                while cap - v.len() < chunks.len() {
                    v.remove(0);
                }
                v.extend(chunks.iter().rev());
                assert_eq!(g.ids(), v);
            }
        }
    }

    // -- One instance ------------------------------------------------------

    fn caps(gpu: usize, cpu: usize, disk: usize) -> TierCapacities {
        TierCapacities {
            gpu_chunks: gpu,
            cpu_chunks: cpu,
            disk_chunks: disk,
        }
    }

    fn req(id: u64, chunks: &[u64], input_tokens: u32) -> Request {
        Request::new(id as i64, id, input_tokens, 0, chunks.to_vec())
    }

    /// One row of a worked example: the request, then `(out chunks, L, g)`,
    /// `G`, and the CPU, disk and GPU lists after it, least recent first.
    struct Row {
        chunks: &'static [u64],
        t: u32,
        out: &'static [u64],
        l: usize,
        g: usize,
        big_g: usize,
        cpu: &'static [u64],
        disk: &'static [u64],
        gpu: &'static [u64],
    }

    fn run_example(tiers: &mut LocalTiers, rows: &[Row]) {
        let mut rm = Remote::new();
        for (i, row) in rows.iter().enumerate() {
            let s = tiers
                .serve(&req(i as u64 + 1, row.chunks, row.t), &mut rm)
                .unwrap();
            let at = format!("request {} ({:?})", i + 1, row.chunks);
            assert_eq!(
                (s.chunks.as_slice(), s.local_chunks, s.gpu_skip_chunks),
                (row.out, row.l, row.g),
                "{at}: (chunks, L, g)"
            );
            assert_eq!(s.gpu_prefix, row.big_g, "{at}: G");
            assert_eq!(tiers.cpu().ids(), row.cpu, "{at}: CPU");
            assert_eq!(tiers.disk().ids(), row.disk, "{at}: disk");
            assert_eq!(tiers.gpu().ids(), row.gpu, "{at}: GPU");
        }
    }

    /// Example 1 of the design document: GPU 4, CPU 4, disk off.
    #[test]
    fn worked_example_1() {
        let mut t = LocalTiers::new(caps(4, 4, 0), 256, 4).unwrap();
        #[rustfmt::skip]
        let rows = [
            Row { chunks: &[1, 2, 3], t: 778, out: &[1, 2, 3], l: 0, g: 0, big_g: 0,
                  cpu: &[1, 2, 3], disk: &[], gpu: &[3, 2, 1] },
            Row { chunks: &[4, 5], t: 522, out: &[4, 5], l: 0, g: 0, big_g: 0,
                  cpu: &[2, 3, 4, 5], disk: &[], gpu: &[2, 1, 5, 4] },
            Row { chunks: &[1, 2, 3, 6], t: 1034, out: &[1, 2, 3, 6], l: 0, g: 2, big_g: 2,
                  cpu: &[3, 4, 5, 6], disk: &[], gpu: &[6, 3, 2, 1] },
            Row { chunks: &[4, 5, 8], t: 778, out: &[8], l: 2, g: 0, big_g: 0,
                  cpu: &[6, 5, 4, 8], disk: &[], gpu: &[1, 8, 5, 4] },
            Row { chunks: &[4, 5], t: 512, out: &[], l: 2, g: 0, big_g: 1,
                  cpu: &[6, 8, 5, 4], disk: &[], gpu: &[1, 8, 5, 4] },
        ];
        run_example(&mut t, &rows);
    }

    /// Example 2 of the design document: GPU 4, CPU 3, disk 5. Covers the
    /// `T - 1` cap (S2, S3, S7), pinning (S8), the disk lookup touch and its
    /// order (S2 to S6), the disk touch on load (S2, S3) and disk-to-CPU
    /// promotion (S7 to S9).
    #[test]
    fn worked_example_2() {
        let mut t = LocalTiers::new(caps(4, 3, 5), 256, 4).unwrap();
        #[rustfmt::skip]
        let rows = [
            Row { chunks: &[1, 2, 3, 4], t: 1024, out: &[1, 2, 3, 4], l: 0, g: 0, big_g: 0,
                  cpu: &[2, 3, 4], disk: &[1, 2, 3, 4], gpu: &[4, 3, 2, 1] },
            Row { chunks: &[1, 2, 3, 4], t: 1024, out: &[], l: 4, g: 0, big_g: 3,
                  cpu: &[2, 3, 4], disk: &[3, 2, 1, 4], gpu: &[4, 3, 2, 1] },
            Row { chunks: &[1, 2, 3], t: 768, out: &[], l: 3, g: 0, big_g: 2,
                  cpu: &[2, 3, 4], disk: &[4, 2, 1, 3], gpu: &[4, 3, 2, 1] },
            Row { chunks: &[1, 2], t: 522, out: &[], l: 2, g: 0, big_g: 2,
                  cpu: &[2, 3, 4], disk: &[4, 3, 2, 1], gpu: &[4, 3, 2, 1] },
            Row { chunks: &[5, 6, 7], t: 778, out: &[5, 6, 7], l: 0, g: 0, big_g: 0,
                  cpu: &[5, 6, 7], disk: &[2, 1, 5, 6, 7], gpu: &[1, 7, 6, 5] },
            Row { chunks: &[5, 6, 7], t: 778, out: &[], l: 3, g: 0, big_g: 3,
                  cpu: &[7, 6, 5], disk: &[2, 1, 5, 6, 7], gpu: &[1, 7, 6, 5] },
            Row { chunks: &[1], t: 256, out: &[], l: 1, g: 0, big_g: 0,
                  cpu: &[6, 5, 1], disk: &[2, 5, 6, 7, 1], gpu: &[7, 6, 5, 1] },
            Row { chunks: &[1, 2, 3, 4], t: 1034, out: &[3, 4], l: 2, g: 0, big_g: 1,
                  cpu: &[1, 3, 4], disk: &[5, 6, 7, 1, 2], gpu: &[4, 3, 2, 1] },
            Row { chunks: &[1, 2, 3], t: 778, out: &[3], l: 2, g: 1, big_g: 3,
                  cpu: &[3, 4, 1], disk: &[5, 6, 7, 1, 2], gpu: &[4, 3, 2, 1] },
        ];
        run_example(&mut t, &rows);
    }

    /// Rules the two worked examples do not check.
    #[test]
    fn steps_not_covered_by_the_examples() {
        // The pins end before step 6: storing 3 evicts 2, a lookup hit.
        let mut t = LocalTiers::new(caps(0, 2, 0), 256, 3).unwrap();
        let mut rm = Remote::new();
        t.serve(&req(1, &[1, 2], 522), &mut rm).unwrap();
        t.serve(&req(2, &[1, 2, 3], 778), &mut rm).unwrap();
        assert_eq!(t.cpu().ids(), [1, 3]);
        assert!(!t.cpu().is_pinned(1));

        // Step 6 touches a chunk the disk already holds.
        let mut t = LocalTiers::new(caps(0, 0, 3), 256, 2).unwrap();
        let mut rm = Remote::new();
        t.serve(&req(1, &[1, 2], 522), &mut rm).unwrap();
        t.serve(&req(2, &[9, 1], 522), &mut rm).unwrap();
        assert_eq!(t.disk().ids(), [2, 9, 1]);

        // The disk lookup starts at c[Lc], with c[0] absent from the disk.
        let mut t = LocalTiers::new(caps(0, 1, 1), 256, 2).unwrap();
        let mut rm = Remote::new();
        t.serve(&req(1, &[1, 2], 522), &mut rm).unwrap();
        t.serve(&req(2, &[1], 266), &mut rm).unwrap();
        assert_eq!((t.cpu().ids(), t.disk().ids()), (vec![1], vec![2]));
        let s = t.serve(&req(3, &[1, 2], 522), &mut rm).unwrap();
        assert_eq!((s.cpu_prefix, s.local_chunks), (1, 2));
    }

    /// Both examples' requests in one trace, for the controls.
    fn control_trace() -> Vec<Request> {
        let rows: [(&[u64], u32); 14] = [
            (&[1, 2, 3], 778),
            (&[4, 5], 522),
            (&[1, 2, 3, 6], 1034),
            (&[4, 5, 8], 778),
            (&[4, 5], 512),
            (&[1, 2, 3, 4], 1024),
            (&[1, 2, 3, 4], 1024),
            (&[1, 2, 3], 768),
            (&[1, 2], 522),
            (&[5, 6, 7], 778),
            (&[5, 6, 7], 778),
            (&[1], 256),
            (&[1, 2, 3, 4], 1034),
            (&[1, 2, 3], 778),
        ];
        rows.iter()
            .enumerate()
            .map(|(i, (c, t))| req(i as u64, c, *t))
            .collect()
    }

    /// All tiers at capacity 0: every request comes out unchanged.
    #[test]
    fn zero_capacity_control() {
        let mut t = LocalTiers::new(caps(0, 0, 0), 256, 4).unwrap();
        let mut rm = Remote::new();
        for r in control_trace() {
            let s = t.serve(&r, &mut rm).unwrap();
            assert_eq!(s.chunks, r.chunks);
            assert_eq!((s.local_chunks, s.gpu_skip_chunks, s.gpu_prefix), (0, 0, 0));
            assert!(t.cpu().is_empty() && t.disk().is_empty() && t.gpu().is_empty());
        }
    }

    /// GPU on, CPU and disk off: `chunks` and `L` are unchanged and only `g`
    /// moves (the GPU does not remove EXISTS traffic).
    #[test]
    fn gpu_only_control() {
        let mut t = LocalTiers::new(caps(4, 0, 0), 256, 4).unwrap();
        let mut rm = Remote::new();
        let mut skipped = 0;
        for r in control_trace() {
            let s = t.serve(&r, &mut rm).unwrap();
            assert_eq!(s.chunks, r.chunks);
            assert_eq!(s.local_chunks, 0);
            assert_eq!(s.gpu_skip_chunks, s.gpu_prefix);
            skipped += s.gpu_skip_chunks;
        }
        assert!(skipped > 0, "the control never exercised the GPU tier");
    }

    // -- Refusals ----------------------------------------------------------

    #[test]
    fn refuses_hybrid_geometry() {
        let geometry = Geometry::new(ModelSizes::explicit(1024, 4096));
        let config = TierConfig {
            gpu_capacity_tokens: 0,
            cpu_bytes: DEFAULT_CPU_BYTES,
            disk_bytes: 0,
        };
        let err = TierCapacities::from_config(&config, &geometry, 256).unwrap_err();
        assert!(
            matches!(&err, Error::Tiers(m) if m.contains("hybrid")),
            "{err}"
        );
    }

    #[test]
    fn refuses_gpu_smaller_than_max_chunks() {
        let err = LocalTiers::new(caps(3, 4, 0), 256, 4).unwrap_err();
        assert!(
            matches!(&err, Error::Tiers(m) if m.contains("3 chunks") && m.contains("max_chunks (4)")),
            "{err}"
        );
        // Equal is enough, and 0 is off.
        LocalTiers::new(caps(4, 4, 0), 256, 4).unwrap();
        LocalTiers::new(caps(0, 4, 0), 256, 4).unwrap();
    }

    #[test]
    fn refuses_repeated_chunk_id() {
        let mut t = LocalTiers::new(caps(4, 4, 4), 256, 4).unwrap();
        let mut rm = Remote::new();
        t.serve(&req(1, &[1, 2], 600), &mut rm).unwrap();
        let before = (t.gpu().ids(), t.cpu().ids(), t.disk().ids());
        let err = t.serve(&req(7, &[3, 1, 3], 900), &mut rm).unwrap_err();
        assert!(
            matches!(&err, Error::Tiers(m) if m.contains("request 7") && m.contains("chunk id 3 twice")),
            "{err}"
        );
        assert_eq!((t.gpu().ids(), t.cpu().ids(), t.disk().ids()), before);
        assert!(!rm.contains(3));
    }

    #[test]
    fn refuses_request_larger_than_gpu() {
        let mut t = LocalTiers::new(caps(2, 4, 0), 256, 2).unwrap();
        let mut rm = Remote::new();
        let err = t.serve(&req(3, &[1, 2, 3], 900), &mut rm).unwrap_err();
        assert!(
            matches!(&err, Error::Tiers(m) if m.contains("request 3")),
            "{err}"
        );
        assert!(t.cpu().is_empty());
    }

    #[test]
    fn capacities_from_config() {
        // 1024 KV bytes per token x 256 tokens = 256 KiB per chunk.
        let mut geometry = Geometry::new(ModelSizes::explicit(1024, 0));
        let config = TierConfig {
            gpu_capacity_tokens: 1000,
            cpu_bytes: (1 << 20) + 1,
            disk_bytes: 0,
        };
        let c = TierCapacities::from_config(&config, &geometry, 256).unwrap();
        assert_eq!(c, caps(3, 4, 0));
        // TP 2 halves one rank's chunk, so a rank holds twice the chunks.
        geometry.tp = 2;
        let c = TierCapacities::from_config(&config, &geometry, 256).unwrap();
        assert_eq!(c, caps(3, 8, 0));
        // MLA: the first rank stores the whole latent.
        geometry.sizes.mla = true;
        let c = TierCapacities::from_config(&config, &geometry, 256).unwrap();
        assert_eq!(c, caps(3, 4, 0));
        assert!(TierCapacities::from_config(&config, &geometry, 0).is_err());
        let zero = Geometry::new(ModelSizes::explicit(0, 0));
        assert!(TierCapacities::from_config(&config, &zero, 256).is_err());
    }

    // -- Instances sharing a remote ----------------------------------------

    fn cluster(kind: RouterKind, n: u32, c: TierCapacities) -> Cluster {
        Cluster::new(Router::new(kind, n, 0).unwrap(), c, 256, 4).unwrap()
    }

    /// A chunk stored through instance 0 is a remote hit on instance 1, and
    /// is not in instance 1's local tiers until instance 1 loads it.
    #[test]
    fn instances_share_the_remote_not_the_local_tiers() {
        let mut c = cluster(RouterKind::RoundRobin, 2, caps(4, 4, 4));
        let (k, s) = c.serve(&req(1, &[1, 2, 3], 778)).unwrap();
        assert_eq!((k, s.remote_prefix, s.stores), (0, 0, 3));
        assert!(c.remote().contains(1) && c.remote().contains(3));
        assert!(c.instance(1).cpu().is_empty() && c.instance(1).gpu().is_empty());

        let (k, s) = c.serve(&req(2, &[1, 2, 3], 778)).unwrap();
        assert_eq!(k, 1);
        assert_eq!(s.chunks, [1, 2, 3]);
        assert_eq!(
            (
                s.local_chunks,
                s.gpu_prefix,
                s.remote_prefix,
                s.loads,
                s.stores
            ),
            (0, 0, 3, 3, 0)
        );
        // Instance 1 loaded the chunks into its own CPU tier; loads do not
        // go to disk.
        assert_eq!(c.instance(1).cpu().ids(), [1, 2, 3]);
        assert!(c.instance(1).disk().is_empty());
        assert_eq!(c.instance(0).disk().ids(), [1, 2, 3]);

        // Back on instance 0, its own CPU tier serves the prefix.
        let (k, s) = c.serve(&req(3, &[1, 2, 3], 778)).unwrap();
        assert_eq!((k, s.local_chunks, s.chunks.len()), (0, 3, 0));
    }

    /// One instance: every router sends every request to it, so the output
    /// is the same (the third control of the design document).
    #[test]
    fn one_instance_gives_the_same_output_for_every_router() {
        let mut trace = control_trace();
        for (i, r) in trace.iter_mut().enumerate() {
            r.session_id = (i % 3 != 0).then_some(i as u64 % 4);
        }
        let run = |kind| {
            let mut c = cluster(kind, 1, caps(4, 3, 5));
            trace
                .iter()
                .map(|r| c.serve(r).unwrap())
                .collect::<Vec<_>>()
        };
        let rr = run(RouterKind::RoundRobin);
        assert!(rr.iter().all(|(k, _)| *k == 0));
        assert!(rr.iter().any(|(_, s)| s.local_chunks > 0));
        assert_eq!(run(RouterKind::Session), rr);
        assert_eq!(run(RouterKind::Prefix), rr);
    }

    #[test]
    fn loads_stores_and_the_a6_count() {
        // Example 2's S8 on one instance: loads 2 (disk), 3 and 4 (remote).
        let mut t = LocalTiers::new(caps(4, 3, 5), 256, 4).unwrap();
        let mut rm = Remote::new();
        let mut last = None;
        for (i, (c, tokens)) in [
            (&[1u64, 2, 3, 4][..], 1024),
            (&[1, 2, 3, 4], 1024),
            (&[1, 2, 3], 768),
            (&[1, 2], 522),
            (&[5, 6, 7], 778),
            (&[5, 6, 7], 778),
            (&[1], 256),
            (&[1, 2, 3, 4], 1034),
        ]
        .into_iter()
        .enumerate()
        {
            let s = t.serve(&req(i as u64, c, tokens), &mut rm).unwrap();
            if i == 0 {
                assert_eq!((s.loads, s.stores), (0, 4));
                assert!(s.exceeds_cpu(3));
            }
            last = Some(s);
        }
        let s8 = last.unwrap();
        assert_eq!((s8.loads, s8.stores), (3, 0));
        assert!(!s8.exceeds_cpu(3));
        assert!(s8.exceeds_cpu(2));
        assert!(!s8.exceeds_cpu(0), "a CPU tier that is off is not counted");
    }

    /// A refused request leaves the router unchanged.
    #[test]
    fn a_refused_request_is_not_routed() {
        let mut c = cluster(RouterKind::RoundRobin, 2, caps(0, 4, 0));
        assert!(c.serve(&req(1, &[1, 1], 600)).is_err());
        assert!(c.remote().is_empty());
        assert_eq!(c.serve(&req(2, &[1], 600)).unwrap().0, 0);
    }
}
