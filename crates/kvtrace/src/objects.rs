//! Request to objects: the KV-cache objects a request writes, with their ids
//! and sizes, for one model geometry.
//!
//! A request's chunks are its full prefix chunks in order: all of the
//! prompt's in a version 1 request trace, the suffix after
//! [`Request::local_chunks`](crate::Request::local_chunks) in a version 2
//! (filtered) one. Object ids do not depend on position, so a suffix maps
//! to the same ids its chunks have in the whole prompt. Each chunk becomes
//! one object per storing tensor-parallel rank; a hybrid model's recurrent
//! state is in a chunk's object or stored beside it ([`StateLayout`]), at
//! the chunks [`StateMode`] picks.
//!
//! Objects come out in prefix order: chunk by chunk, each chunk's objects in
//! rank order, then its separate state objects (if any) in rank order.
//!
//! # Objects
//!
//! The defaults follow LMCache v0.5.5 (commit 05a013b):
//!
//! * One object is one chunk across all layers (LMCache's chunk is 256 tokens
//!   by default, `lmcache/v1/config.py:90`; here the chunk length comes from
//!   the request trace). Its KV is the chunk's token count times the
//!   model's KV bytes per token.
//! * With tensor parallelism each rank stores its own shard as a separate
//!   object (the key includes the worker id, `lmcache/utils.py:389-441`). A
//!   shard is `1/min(tp, kv_heads)` of the KV, since vLLM replicates KV heads
//!   once `tp` reaches their count; see [`Geometry`]. MLA models are the
//!   exception: only the first rank stores, and it stores the full latent
//!   (`save_only_first_rank`, `cache_engine.py:116-119`).
//!
//! # Hybrid models
//!
//! Linear-attention layers keep a recurrent state per sequence instead of
//! per-token KV. A snapshot is that state at one token position, which a
//! later request needs to resume computing there; vLLM keeps one at the
//! end of a scheduler step that ends on a block boundary. vLLM's null block
//! is block 0 of its pool, a placeholder that belongs to no request; a block
//! table entry with no block points at it. The sizes and counts here are LMCache
//! v0.5.5's multiprocess server with vLLM v0.31.0 (db9527a), worked out
//! from their source; nobody has run LMCache to check them.
//!
//! * A chunk must be a whole number of vLLM blocks, and its recurrent pages
//!   are one page per linear-attention layer, the chunk's last block's,
//!   whatever the number of blocks ([`Geometry::hybrid_layout`]).
//! * [`StateLayout::Separate`] (`--separate-object-groups`, the default
//!   here, because LMCache's documentation requires it for hybrid models):
//!   the KV object is stored at every chunk and the state object at chunks
//!   with a snapshot, because LMCache does not store an object group whose
//!   blocks in the chunk are all the null block (`all_null_chunk_masks`,
//!   `lmcache/v1/multiprocess/modules/lmcache_driven_transfer.py:136-174`,
//!   applied at `1141-1150`).
//! * [`StateLayout::Combined`] (the server's flag default): every chunk
//!   object holds its KV and its recurrent pages, which hold a snapshot
//!   only at some chunks; elsewhere LMCache copies the null block. So
//!   every write of an id has one size.
//! * [`StateMode::Steps`] (the default) places snapshots where one request's
//!   scheduler steps end ([`ObjectMapper::objects_with`]);
//!   [`StateMode::PerRequest`] at the request's last chunk;
//!   [`StateMode::PerChunk`] at every chunk. With the default step budget
//!   ([`Geometry::max_num_batched_tokens`]) each step is one block, so
//!   `Steps` places a snapshot at every chunk through the prompt's last
//!   block boundary.
//!
//! Not modelled:
//!
//! * Other requests in a scheduler step. They share
//!   `max_num_batched_tokens`, so a request's steps can be shorter than
//!   alone and its snapshots fall elsewhere; that depends on the whole
//!   batch. With the default budget a step is one block, the tail after the
//!   last block boundary, or none, so sharing does not move the snapshots.
//! * A hit in the remote store, unless the consumer passes it
//!   ([`Prefill::hit_chunks`]): `kv expand` starts each prefill at the
//!   request's first chunk given.
//! * A separate state object holding the null block's bytes. With two or
//!   more blocks per chunk, LMCache tests a chunk for null on all its
//!   blocks (`lmcache_driven_transfer.py:1141-1150`) and only then keeps
//!   the last block (`1152-1154`, `downsample_and_stage_block_ids` at
//!   `177-251`). When a step ends inside a chunk, on a block boundary that
//!   is not the chunk's end, and the step that completes the chunk does
//!   not end at its end, that interior block is real and the last is null
//!   (LMCache's request tracker appends each block id when it is allocated
//!   and keeps it when vLLM frees the block,
//!   `lmcache/integration/vllm/lmcache_mp_metadata.py:132-143`). LMCache
//!   then stores a state object copied from the null block, and its lookup
//!   counts it as present. For one request alone whose prefill starts at a
//!   chunk boundary, this needs a step of `floor(B / b)` blocks that does
//!   not divide the blocks per chunk (`B` the step budget, `b` the block
//!   size): Qwen3-Next-80B at TP 1 with 1,088-token chunks (2 blocks) and
//!   `B` = 8,192 (15 blocks) has a step end in the middle of the chunks at
//!   indexes 7 and 22 (from 0) of a 30-chunk prompt. In a shared batch, or
//!   after a hit in vLLM's local cache that ends inside a chunk, any step
//!   of two or more blocks can cause it. With the default budget no step is
//!   longer than one block and it does not happen.
//! * Chunks completed by generated tokens. LMCache also stores a chunk that
//!   decode fills (`lmcache/integration/vllm/lmcache_mp_metadata.py:188-280`),
//!   and decode leaves a snapshot at each block boundary it crosses. The
//!   request traces hold prompts only.
//! * vLLM options and paths that change the block size or the steps: an
//!   attention backend whose kernel block alignment is above 16 tokens,
//!   `mamba_cache_mode="all"`, `prefix_match_unit` (fine-grained prefix
//!   hits, off by default), Eagle's block drop, and speculative decoding
//!   (which also widens the convolution state,
//!   `vllm/model_executor/layers/mamba/mamba_utils.py:289-293`). The
//!   shared-prefix junction stop is on by default: when vLLM's own prefix
//!   cache has a longer attention hit than the hit both groups agree on, a
//!   step stops at the attention hit's end rounded down to a block
//!   (`vllm/v1/core/sched/scheduler.py:496-507`,
//!   `vllm/v1/core/kv_cache_coordinator.py:970-973`,
//!   `vllm/v1/core/kv_cache_manager.py:312-318`). It depends on vLLM's
//!   local cache, which a request trace does not record.
//! * Attention backends that split a block into smaller kernel blocks.
//!   FlashInfer, vLLM's first choice on compute capability 10.x
//!   (`vllm/platforms/cuda.py:158-166`), supports kernel blocks of 16, 32
//!   and 64 tokens without its large-page kernel
//!   (`vllm/v1/attention/backends/flashinfer.py:447-449`), so a 544-token
//!   block runs as 17 kernel blocks of 32 (`vllm/v1/worker/utils.py:371-392`).
//!   vLLM v0.31 hands the connector a 4-D view per layer
//!   (`vllm/v1/kv_cache_interface.py:361`), and LMCache's edit for split
//!   blocks matches only 5-D tensors
//!   (`lmcache/integration/vllm/kv_cache_group_edits.py:296-305`). Read
//!   from the source, LMCache would then store 32 of every 544 attention
//!   tokens. FlashAttention keeps the 544-token block (`MultipleOf(16)`)
//!   and is what the sizes here assume.
//! * The state dtype: `mamba_ssm_dtype` is applied whenever a config sets
//!   it, which is broader than vLLM ([`ModelSizes::from_config`](crate::ModelSizes::from_config)).
//!
//! # Object ids
//!
//! An id is what the store keys the object on:
//! `chunk << 16 | slot << 12 | rank` ([`obj_id`]).
//!
//! * [`StateLayout::Combined`]: with `separate_object_groups` off (the
//!   default), LMCache has one object group per chunk, stored as one object
//!   keyed by the chunk (`kv_layer_groups.py:682-687`). So a chunk has one id
//!   per rank, slot 0, whether or not a write carries a snapshot
//!   ([`ObjectKind::KvWithState`] or [`ObjectKind::Kv`]).
//! * [`StateLayout::Separate`]: LMCache's object key includes the object
//!   group (`ObjectKey.object_group_id`, `lmcache/v1/distributed/api.py:548-556`),
//!   so the recurrent pages have their own key, slot 1
//!   ([`ObjectKind::State`]); the chunk's KV object keeps slot 0.
//!
//! [`ObjectKind`] says what a write holds; it is not part of the id except
//! that a separate state object has its own slot ([`ObjectKind::key_slot`]).
//!
//! # Writes
//!
//! [`ObjectMapper::objects`] lists the objects a request writes: every chunk
//! of its prefix. Which of those a store actually accepts depends on its
//! write rule, and LMCache has two:
//!
//! * Insert-if-absent: the multiprocess store reserves only keys that are
//!   not present (`reserve_write(..., "new")`,
//!   `distributed/storage_manager.py:182-200`, `l1_manager.py:455-458`; called
//!   from `multiprocess/modules/lmcache_driven_transfer.py:1212-1214` and
//!   `server_transfer.py:213-215`).
//! * SET: the in-process remote backends put every object they are given,
//!   without checking whether the store holds the key
//!   (`storage_backend/remote_backend.py:263-270`, `323-331`). The tests
//!   here model this as a SET of every chunk after the lookup's prefix hit.
//!
//! For hybrid models only insert-if-absent applies in LMCache v0.5.5. vLLM
//! requires its hybrid KV cache manager (HMA) for hybrid SSM models and
//! fails at startup when the KV connector does not support it
//! (`vllm/config/vllm.py:2251-2270`). Only LMCache's multiprocess connector
//! declares that support (`LMCacheMPConnector(KVConnectorBase_V1,
//! SupportsHMA)`, `lmcache/integration/vllm/lmcache_mp_connector.py:448`),
//! and it uses insert-if-absent. The in-process connector that reaches the
//! SET path does not (vLLM's `LMCacheConnectorV1`,
//! `kv_connector/v1/lmcache_connector.py:68`; LMCache's adapter reads only
//! `block_ids[0]`, `vllm_v1_adapter.py:168-179`). The SET examples below
//! therefore describe a store with that rule, not LMCache.
//!
//! Under SET the combined layout can lose a stored snapshot: a later request
//! that writes the same chunk without a snapshot replaces the
//! state-carrying object. Example, per-request state: A = [1, 2, 3] is
//! stored, chunk 2 is evicted, B = [1, 2, 3, 4] misses at chunk 2 and
//! writes chunks 2-4, which replaces chunk 3's object with one without a
//! snapshot; a repeat of A then reuses nothing under SET and 3 chunks under
//! insert-if-absent. The separate layout keeps chunk 3's state object either
//! way. Chunks that are present but not resumable are not rewritten under
//! SET (they are inside the prefix hit); under insert-if-absent only absent
//! keys are written, so the separate layout can add a snapshot to such a
//! chunk and the combined layout cannot (A = [1, 2, 3], then [1, 2] twice:
//! the second [1, 2] reuses 2 chunks only with separate, insert-if-absent).
//!
//! # Reuse
//!
//! Which stored objects a later request can reuse is the consumer's rule,
//! not this module's:
//!
//! * A chunk counts as present only if every storing rank's object is
//!   present, so without recurrent state the usable prefix is the minimum
//!   over ranks. MLA models have one storing rank (the first), so only
//!   rank 0 is looked up.
//! * For a model without recurrent state, the whole present prefix is
//!   usable.
//! * For a hybrid model, a prefix is usable only through the last present
//!   chunk whose stored object carries a snapshot: the linear-attention layers
//!   need the state where computation resumes, so a prefix that ends at a
//!   chunk without one cannot be resumed from. [`ObjectMapper::lookup_ids`]
//!   gives the ids to probe at a chunk. Combined: the one id; whether the
//!   object stored there carries a snapshot depends on the write that stored
//!   it, so the consumer must remember it ([`KvObject::kind`],
//!   [`ObjectKind::carries_state`]). Separate: the KV id and the state id; a
//!   prefix of `n` chunks is usable when the KV ids of its first `n` chunks
//!   and the state id of the `n`-th (`chunk_index` `n - 1`) are present on
//!   every storing rank, and the hit is the largest such `n`. That is
//!   LMCache's rule (`lmcache/v1/distributed/bitmap_ops/fold.py:1-31`,
//!   `79-91`), and not the minimum of the ranks' own usable prefixes: with the
//!   state only at chunk 5 on one rank and only at chunk 3 on another, there
//!   is no hit. With the combined layout LMCache's lookup treats the one
//!   object group as full attention and does not check for a snapshot
//!   (`kv_layer_groups.py:602-639`, `get_attn_desc`), so its hit can end at a
//!   chunk whose pages are the null block.
//!
//! Under [`StateMode::PerRequest`] a request's snapshot sits on its own last
//! chunk, so a later request with a longer prompt can resume through that
//! chunk but not at an earlier one.

use crate::geometry::{overflow, Geometry, Sharding, StateLayout, StateMode};
use crate::Error;

/// Bits of an object id that hold the chunk id.
pub const CHUNK_ID_BITS: u32 = 48;
pub(crate) const SLOT_BITS: u32 = 4;
pub(crate) const RANK_BITS: u32 = 12;

/// Key slot of a chunk's own object: its KV, or KV and state together with
/// the combined layout.
pub const SLOT_CHUNK: u64 = 0;
/// Key slot of a separate state object.
pub const SLOT_STATE: u64 = 1;

/// What a write holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ObjectKind {
    /// Per-token KV of one chunk. With the combined layout and a hybrid
    /// model, also its recurrent pages without a snapshot.
    Kv,
    /// A recurrent-state snapshot on its own (separate layout).
    State,
    /// A chunk's KV and a state snapshot in one object (combined layout).
    /// Same id and size as the chunk's [`Kv`](Self::Kv) writes, whose
    /// recurrent pages hold no snapshot.
    KvWithState,
}

impl ObjectKind {
    /// Whether a write of this kind holds a recurrent-state snapshot
    /// ([`State`](Self::State) or [`KvWithState`](Self::KvWithState)). For a
    /// hybrid model, a cached prefix can be resumed only at a chunk whose
    /// stored object carries state; see the
    /// [module docs](self#reuse).
    pub fn carries_state(self) -> bool {
        matches!(self, Self::State | Self::KvWithState)
    }

    /// The key slot this kind is stored under: [`SLOT_STATE`] for
    /// [`State`](Self::State), [`SLOT_CHUNK`] otherwise.
    pub fn key_slot(self) -> u64 {
        match self {
            Self::Kv | Self::KvWithState => SLOT_CHUNK,
            Self::State => SLOT_STATE,
        }
    }
}

/// Pack `(chunk, kind's key slot, rank)` into an object id:
/// `chunk << 16 | slot << 12 | rank`. [`ObjectKind::Kv`] and
/// [`ObjectKind::KvWithState`] give the same id.
///
/// Errors if `chunk` does not fit 48 bits or `rank` 12 bits.
pub fn obj_id(chunk: u64, kind: ObjectKind, rank: u64) -> Result<u64, Error> {
    if chunk >= 1 << CHUNK_ID_BITS || rank >= 1 << RANK_BITS {
        return Err(Error::InvalidFormat(format!(
            "kvtrace: obj_id field out of range (chunk {chunk}, rank {rank})"
        )));
    }
    Ok(pack(chunk, kind.key_slot(), rank))
}

fn pack(chunk: u64, slot: u64, rank: u64) -> u64 {
    (chunk << SLOT_BITS | slot) << RANK_BITS | rank
}

/// Unpack an object id made by [`obj_id`] into `(chunk, slot, rank)`.
pub fn obj_id_fields(id: u64) -> (u64, u64, u64) {
    (
        id >> (SLOT_BITS + RANK_BITS),
        id >> RANK_BITS & ((1 << SLOT_BITS) - 1),
        id & ((1 << RANK_BITS) - 1),
    )
}

/// Text for trace metadata describing the [`obj_id`] layout.
pub fn obj_id_layout() -> String {
    format!(
        "chunk<<{} | slot<<{RANK_BITS} | rank; slot 0 = the chunk's object \
         (KV, or KV and state with the combined layout), 1 = separate state object",
        SLOT_BITS + RANK_BITS
    )
}

/// One object a request writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KvObject {
    /// Object id ([`obj_id`]).
    pub obj_id: u64,
    /// Bytes this rank stores for the object in this write.
    pub size: u64,
    /// Tensor-parallel rank that stores the object.
    pub rank: u64,
    /// What this write holds.
    pub kind: ObjectKind,
    /// 0-based position of the object's chunk in the chunks given to
    /// [`ObjectMapper::objects`]. For a request from a version 2 file those
    /// are a suffix of the prompt, and the prompt position is
    /// [`Request::local_chunks`](crate::Request::local_chunks) plus this.
    /// Every rank's object for a chunk, and its separate state objects,
    /// share it.
    pub chunk_index: u32,
}

/// The ids a lookup probes at one chunk and rank; see
/// [`ObjectMapper::lookup_ids`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LookupIds {
    /// The chunk's object (slot 0): its KV, or KV and state when combined.
    pub object: u64,
    /// The separate state object's id (slot 1), with the separate layout
    /// for a model with recurrent state; `None` otherwise.
    pub state: Option<u64>,
}

/// Where a request's prefill starts and how long its prompt is, for
/// [`StateMode::Steps`]; see [`ObjectMapper::objects_with`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Prefill {
    /// Prompt position (in chunks) of the first chunk given: 0 for a version
    /// 1 request, [`Request::local_chunks`](crate::Request::local_chunks)
    /// for a version 2 one.
    pub first_chunk: u64,
    /// Chunks at the start of those given that the request finds in a cache
    /// and does not compute. With [`StateMode::Steps`] its prefill starts
    /// after them and they carry no snapshot from this request; the other
    /// modes ignore it. The iterator still lists these chunks' objects
    /// (without snapshots); a replayer that found the hit skips them.
    pub hit_chunks: u64,
    /// Prompt length in tokens ([`Request::input_tokens`](crate::Request::input_tokens)).
    /// A value below the tokens of the full chunks counts as those. A value
    /// beyond them can put the prompt's last block boundary past the last
    /// chunk given, in a partial chunk or in chunks the trace does not
    /// list, so that chunk gets a snapshot only if a step ends there.
    pub prompt_tokens: u64,
}

impl Prefill {
    /// A request's prefill as `kv expand` writes it: from its first chunk
    /// given, with no hit. A version 2 file's local tiers' hit precedes its
    /// chunks, so its prefill starts at prompt chunk
    /// [`Request::local_chunks`](crate::Request::local_chunks).
    pub fn of(request: &crate::Request) -> Self {
        Self {
            first_chunk: u64::from(request.local_chunks),
            hit_chunks: 0,
            prompt_tokens: u64::from(request.input_tokens),
        }
    }
}

/// Maps a request's chunks to objects for one geometry and chunk length.
#[derive(Debug, Clone)]
pub struct ObjectMapper {
    sharding: Sharding,
    state_mode: StateMode,
    state_layout: StateLayout,
    has_state: bool,
    chunk_tokens: u64,
    /// vLLM block size of a hybrid model ([`crate::HybridLayout::block_tokens`]);
    /// `chunk_tokens` without recurrent state.
    block_tokens: u64,
    /// The step budget: [`Geometry::max_num_batched_tokens`], or
    /// `2 × block_tokens - 1` when that is `None`.
    budget: u64,
    /// Tokens one scheduler step advances a prefill by: the step budget
    /// rounded down to whole blocks.
    step_tokens: u64,
    kv_size: u64,
    /// Recurrent pages one rank stores per chunk ([`crate::HybridLayout::state_bytes`]);
    /// 0 without recurrent state.
    state_size: u64,
}

impl ObjectMapper {
    /// Check the geometry ([`Geometry::sharding`], [`Geometry::hybrid_layout`])
    /// and compute the object sizes for chunks of `chunk_tokens` tokens.
    ///
    /// Errors: `chunk_tokens` is 0; a size overflows `u64`; for a hybrid
    /// model, `chunk_tokens` is not a multiple of vLLM's block size
    /// (LMCache refuses it); with [`StateMode::Steps`], the step budget
    /// [`Geometry::max_num_batched_tokens`] is below one block (LMCache's
    /// connector refuses it, `lmcache/integration/vllm/lmcache_mp_connector.py:332-340`,
    /// because a step must advance a whole block). The step budget
    /// defaults to `2 × block - 1` ([`max_num_batched_tokens`](Self::max_num_batched_tokens)).
    pub fn new(geometry: &Geometry, chunk_tokens: u64) -> Result<Self, Error> {
        if chunk_tokens == 0 {
            return Err(Error::InvalidFormat("kvtrace: chunk_tokens is 0".into()));
        }
        let sharding = geometry.sharding()?;
        let kv_size = sharding
            .kv_per_token
            .checked_mul(chunk_tokens)
            .ok_or_else(overflow)?;
        let layout = geometry.hybrid_layout(chunk_tokens)?;
        let (block_tokens, state_size) = match layout {
            Some(l) => (l.block_tokens, l.state_bytes),
            None => (chunk_tokens, 0),
        };
        let has_state = layout.is_some();
        // block_tokens >= 1 because chunk_tokens is.
        let budget = match geometry.max_num_batched_tokens {
            Some(b) => b,
            None if has_state => block_tokens.checked_mul(2).ok_or_else(overflow)? - 1,
            // Unused without recurrent state.
            None => block_tokens,
        };
        if has_state && geometry.state_mode == StateMode::Steps && budget < block_tokens {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: max_num_batched_tokens {budget} is below the {block_tokens}-token \
                 block; LMCache requires every prefill step to advance at least one block"
            )));
        }
        if has_state && kv_size.checked_add(state_size).is_none() {
            return Err(overflow());
        }
        Ok(Self {
            sharding,
            state_mode: geometry.state_mode,
            state_layout: geometry.state_layout,
            has_state,
            chunk_tokens,
            block_tokens,
            budget,
            step_tokens: budget / block_tokens * block_tokens,
            kv_size,
            state_size,
        })
    }

    /// The per-rank split the sizes come from.
    pub fn sharding(&self) -> &Sharding {
        &self.sharding
    }

    /// Whether the model has a recurrent state to store.
    pub fn has_state(&self) -> bool {
        self.has_state
    }

    /// vLLM's block size for a hybrid model, `None` without recurrent state.
    pub fn block_tokens(&self) -> Option<u64> {
        self.has_state.then_some(self.block_tokens)
    }

    /// The step budget [`StateMode::Steps`] places snapshots with, for a
    /// model with recurrent state in that mode: [`Geometry::max_num_batched_tokens`],
    /// or `2 × block - 1` when it is `None`. `None`
    /// without recurrent state or in another mode.
    pub fn max_num_batched_tokens(&self) -> Option<u64> {
        (self.has_state && self.state_mode == StateMode::Steps).then_some(self.budget)
    }

    /// Bytes of recurrent pages one rank stores per chunk (in the chunk's
    /// object with the combined layout, in the state object with the
    /// separate one); 0 without recurrent state.
    pub fn state_size(&self) -> u64 {
        self.state_size
    }

    /// The size of a chunk's own object (slot 0) for one rank: its KV, plus
    /// the recurrent pages with the combined layout. Every write of it has
    /// this size.
    pub fn chunk_object_size(&self) -> u64 {
        match (self.has_state, self.state_layout) {
            (true, StateLayout::Combined) => self.kv_size + self.state_size,
            _ => self.kv_size,
        }
    }

    /// The largest object this mapper can produce, in bytes.
    pub fn max_object_size(&self) -> u64 {
        match (self.has_state, self.state_layout) {
            (true, StateLayout::Separate) => self.kv_size.max(self.state_size),
            _ => self.chunk_object_size(),
        }
    }

    /// The ids a lookup probes for `chunk` at `rank`. A hybrid model's prefix
    /// can resume at the chunk only if its stored object carries state: with
    /// the combined layout the consumer knows that from the write that
    /// stored [`LookupIds::object`]; with the separate layout
    /// [`LookupIds::state`] must be present on every storing rank. See the
    /// [module docs](self#reuse).
    ///
    /// Errors if `chunk` does not fit 48 bits or `rank` is not a storing
    /// rank.
    pub fn lookup_ids(&self, chunk: u64, rank: u64) -> Result<LookupIds, Error> {
        if rank >= self.sharding.ranks {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: rank {rank} is not one of the {} storing ranks",
                self.sharding.ranks
            )));
        }
        let object = obj_id(chunk, ObjectKind::Kv, rank)?;
        let state = (self.has_state && self.state_layout == StateLayout::Separate)
            .then(|| pack(chunk, SLOT_STATE, rank));
        Ok(LookupIds { object, state })
    }

    /// The objects a request whose full chunks are `chunks` writes, in prefix
    /// order, for a prompt of exactly those chunks computed from the first:
    /// [`objects_with`](Self::objects_with) with a default [`Prefill`].
    ///
    /// For a hybrid model with [`StateMode::Steps`] use `objects_with`
    /// instead when the prompt is longer than the chunks (a tail after the
    /// last full chunk that holds a whole block, or a version 2 suffix whose
    /// prompt starts earlier) or the request has a hit: this method places
    /// snapshots as if neither were so.
    pub fn objects<'a>(&'a self, chunks: &'a [u64]) -> Result<Objects<'a>, Error> {
        self.objects_with(chunks, Prefill::default())
    }

    /// The objects of a request whose full chunks are `chunks`, in prefix
    /// order. `prefill` places the chunks in the prompt; only
    /// [`StateMode::Steps`] reads it. Chunks inside [`Prefill::hit_chunks`]
    /// are listed too, without snapshots; a replayer that found the hit
    /// skips their objects. Errors if a chunk id does not fit 48 bits or
    /// there are more than `u32::MAX` chunks (a chunk index is a `u32`).
    ///
    /// # Snapshots with [`StateMode::Steps`]
    ///
    /// vLLM v0.31's align mode keeps a request's recurrent state at the end
    /// of each scheduler step that ends on a block boundary
    /// (`vllm/config/cache.py:190-198`), and LMCache stores the chunks a
    /// step completed after the step (`lmcache/integration/vllm/lmcache_mp_metadata.py:188-260`
    /// `GetStoreMetadata`), keeping each chunk's last block
    /// ([`Geometry::hybrid_layout`]). So a chunk carries a snapshot exactly
    /// when a step ends at its last token. For one request alone,
    /// `Scheduler._mamba_block_aligned_split` (`vllm/v1/core/sched/scheduler.py:414-527`)
    /// gives these steps, with `b` the block size, `B` the step budget and
    /// `P` the prompt length:
    ///
    /// * A step computes up to `B` tokens; one that does not finish the
    ///   prefill ends at a block boundary, so steps advance by
    ///   `floor(B / b) × b` tokens from where the prefill starts (after the
    ///   hit; a hit is whole chunks, so whole blocks).
    /// * No step runs past `floor(P / b) × b`, the last block boundary in
    ///   the prompt, so one step ends there; the last step ends at `P`,
    ///   which is not cached unless it is a block boundary.
    ///
    /// The chunks that carry a snapshot are those whose end is one of these
    /// boundaries. This takes the step budget as the request's own: with
    /// other requests in the batch, a step gets what is left of
    /// `max_num_batched_tokens` after them (`scheduler.py:680-683`), so its
    /// steps can be shorter and fall elsewhere, which a request alone does
    /// not determine. With the default budget sharing does not move the
    /// snapshots. The stop for fine-grained prefix hits is off by default.
    /// The shared-prefix junction stop is on, rounded down to a block
    /// (`scheduler.py:496-507`), and depends on vLLM's local cache, so it is
    /// not modelled.
    ///
    /// With the default budget, `2 × b - 1`, each step advances one block,
    /// so every chunk from the start of the prefill to the last block
    /// boundary carries a snapshot.
    pub fn objects_with<'a>(
        &'a self,
        chunks: &'a [u64],
        prefill: Prefill,
    ) -> Result<Objects<'a>, Error> {
        if chunks.len() > u32::MAX as usize {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: a request has {} chunks, more than u32::MAX",
                chunks.len()
            )));
        }
        if let Some(&c) = chunks.iter().find(|&&c| c >= 1 << CHUNK_ID_BITS) {
            return Err(Error::InvalidFormat(format!(
                "kvtrace: chunk id {c} does not fit the {CHUNK_ID_BITS} bits of an obj_id"
            )));
        }
        let c = self.chunk_tokens;
        let b = self.block_tokens;
        let full_end = prefill
            .first_chunk
            .checked_add(chunks.len() as u64)
            .and_then(|n| n.checked_mul(c))
            .ok_or_else(overflow)?;
        let prompt = prefill.prompt_tokens.max(full_end);
        let start = prefill
            .first_chunk
            .checked_add(prefill.hit_chunks)
            .and_then(|n| n.checked_mul(c))
            .ok_or_else(overflow)?;
        Ok(Objects {
            mapper: self,
            chunks,
            steps: Steps {
                first_chunk: prefill.first_chunk,
                hit_chunks: prefill.hit_chunks,
                start,
                last_boundary: prompt / b * b,
            },
            chunk: 0,
            step: 0,
        })
    }

    /// `(kind, size)` of chunk `i`'s rank objects, and whether a separate
    /// state object follows them.
    fn chunk_plan(&self, i: usize, n: usize, steps: &Steps) -> (ObjectKind, u64, bool) {
        let snap = self.has_state
            && match self.state_mode {
                StateMode::PerChunk => true,
                StateMode::PerRequest => i + 1 == n,
                StateMode::Steps => steps.snapshot_at(i as u64, self),
            };
        let size = self.chunk_object_size();
        match (snap, self.state_layout) {
            (true, StateLayout::Combined) => (ObjectKind::KvWithState, size, false),
            (true, StateLayout::Separate) => (ObjectKind::Kv, size, true),
            (false, _) => (ObjectKind::Kv, size, false),
        }
    }
}

/// Where a request's scheduler steps end, for [`StateMode::Steps`].
#[derive(Debug, Clone, Copy)]
struct Steps {
    first_chunk: u64,
    hit_chunks: u64,
    /// Prompt position (tokens) where the prefill starts.
    start: u64,
    /// The last block boundary in the prompt.
    last_boundary: u64,
}

impl Steps {
    /// Whether a step ends at the end of chunk `i` of those given.
    fn snapshot_at(&self, i: u64, m: &ObjectMapper) -> bool {
        if i < self.hit_chunks {
            return false;
        }
        // Cannot overflow: objects_with() checked the end of the last chunk.
        let end = (self.first_chunk + i + 1) * m.chunk_tokens;
        end == self.last_boundary
            || (end < self.last_boundary && (end - self.start).is_multiple_of(m.step_tokens))
    }
}

/// Iterator over a request's objects; see [`ObjectMapper::objects`].
#[derive(Debug, Clone)]
pub struct Objects<'a> {
    mapper: &'a ObjectMapper,
    chunks: &'a [u64],
    steps: Steps,
    /// Index of the current chunk.
    chunk: usize,
    /// Position within the chunk: ranks `0..ranks` are its main objects,
    /// `ranks..2 * ranks` its separate state objects.
    step: u64,
}

impl Iterator for Objects<'_> {
    type Item = KvObject;

    fn next(&mut self) -> Option<KvObject> {
        let ranks = self.mapper.sharding.ranks;
        loop {
            let &chunk = self.chunks.get(self.chunk)?;
            let (kind, size, separate) =
                self.mapper
                    .chunk_plan(self.chunk, self.chunks.len(), &self.steps);
            let per_chunk = if separate { 2 * ranks } else { ranks };
            if self.step >= per_chunk {
                self.chunk += 1;
                self.step = 0;
                continue;
            }
            let (kind, size, rank) = if self.step < ranks {
                (kind, size, self.step)
            } else {
                (ObjectKind::State, self.mapper.state_size, self.step - ranks)
            };
            self.step += 1;
            return Some(KvObject {
                // Chunk ids and ranks were range-checked by objects_with() and
                // Geometry::sharding().
                obj_id: pack(chunk, kind.key_slot(), rank),
                size,
                rank,
                kind,
                // objects_with() checked that the chunk count fits u32.
                chunk_index: self.chunk as u32,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::ModelSizes;

    /// Explicit hybrid sizes (a chunk is one block) with the combined
    /// layout and an 8,192-token step budget, so that a prompt of a few
    /// 256-token chunks is one step. Tests of the defaults build their own.
    fn explicit_hybrid() -> Geometry {
        let mut g = Geometry::new(ModelSizes::explicit(10, 1000));
        g.state_layout = StateLayout::Combined;
        g.max_num_batched_tokens = Some(8192);
        g
    }

    fn id(chunk: u64, kind: ObjectKind, rank: u64) -> u64 {
        obj_id(chunk, kind, rank).unwrap()
    }

    /// `(obj_id, size)` of each object.
    fn ids_sizes(g: &Geometry, chunk_tokens: u64, chunks: &[u64]) -> Vec<(u64, u64)> {
        let m = ObjectMapper::new(g, chunk_tokens).unwrap();
        m.objects(chunks)
            .unwrap()
            .map(|o| (o.obj_id, o.size))
            .collect()
    }

    #[test]
    fn obj_id_layout_and_fields() {
        assert_eq!(id(0, ObjectKind::Kv, 0), 0);
        assert_eq!(id(1, ObjectKind::Kv, 0), 1 << 16);
        // KV with state shares the chunk's id; a separate state object has
        // slot 1.
        assert_eq!(id(0, ObjectKind::KvWithState, 0), 0);
        assert_eq!(id(0, ObjectKind::State, 0), 1 << 12);
        assert_eq!(id(0, ObjectKind::Kv, 7), 7);
        assert_eq!(
            id(5 << 8 | 3, ObjectKind::State, 9),
            5 << 24 | 3 << 16 | 1 << 12 | 9
        );
        assert!(obj_id(1 << 48, ObjectKind::Kv, 0).is_err());
        assert!(obj_id(0, ObjectKind::Kv, 4096).is_err());
        for (c, k, r) in [
            (0, ObjectKind::Kv, 0),
            (5, ObjectKind::State, 9),
            ((1 << 48) - 1, ObjectKind::KvWithState, 4095),
        ] {
            assert_eq!(obj_id_fields(id(c, k, r)), (c, k.key_slot(), r));
        }
        assert_eq!(ObjectKind::Kv.key_slot(), SLOT_CHUNK);
        assert_eq!(ObjectKind::KvWithState.key_slot(), SLOT_CHUNK);
        assert_eq!(ObjectKind::State.key_slot(), SLOT_STATE);
        assert!(!ObjectKind::Kv.carries_state());
        assert!(ObjectKind::State.carries_state());
        assert!(ObjectKind::KvWithState.carries_state());
    }

    /// The chunks that carry state, by chunk index, are where a hybrid
    /// prefix can resume: the last chunk under per-request state and under
    /// steps for a prompt shorter than one step, every chunk under per-chunk
    /// state, in either layout.
    #[test]
    fn resumable_chunks_follow_the_state_mode() {
        let resumable = |mode, layout| -> Vec<u32> {
            let mut g = explicit_hybrid();
            g.state_mode = mode;
            g.state_layout = layout;
            let m = ObjectMapper::new(&g, 256).unwrap();
            let mut idx: Vec<u32> = m
                .objects(&[1, 2, 3])
                .unwrap()
                .filter(|o| o.kind.carries_state())
                .map(|o| o.chunk_index)
                .collect();
            idx.dedup();
            idx
        };
        for layout in [StateLayout::Combined, StateLayout::Separate] {
            assert_eq!(resumable(StateMode::Steps, layout), [2]);
            assert_eq!(resumable(StateMode::PerRequest, layout), [2]);
            assert_eq!(resumable(StateMode::PerChunk, layout), [0, 1, 2]);
        }
    }

    #[test]
    fn dense_one_object_per_chunk() {
        let g = Geometry::new(ModelSizes::explicit(10, 0));
        assert_eq!(
            ids_sizes(&g, 256, &[4, 9, 4]),
            [
                (id(4, ObjectKind::Kv, 0), 2560),
                (id(9, ObjectKind::Kv, 0), 2560),
                (id(4, ObjectKind::Kv, 0), 2560),
            ]
        );
        assert!(ids_sizes(&g, 256, &[]).is_empty());
    }

    #[test]
    fn tp_split_and_mla_first_rank() {
        let mut g = Geometry::new(ModelSizes::explicit(12, 0));
        g.tp = 4;
        let m = ObjectMapper::new(&g, 256).unwrap();
        let got: Vec<KvObject> = m.objects(&[7, 8]).unwrap().collect();
        let want: Vec<KvObject> = [(7, 0), (8, 1)]
            .iter()
            .flat_map(|&(c, i)| {
                (0..4).map(move |r| KvObject {
                    obj_id: id(c, ObjectKind::Kv, r),
                    size: 768,
                    rank: r,
                    kind: ObjectKind::Kv,
                    chunk_index: i,
                })
            })
            .collect();
        assert_eq!(got, want);

        g.sizes.mla = true;
        assert_eq!(ids_sizes(&g, 256, &[7]), [(id(7, ObjectKind::Kv, 0), 3072)]);
    }

    #[test]
    fn hybrid_state_modes_and_layouts() {
        let mut g = explicit_hybrid();
        g.tp = 2;
        let rows = |g: &Geometry| -> Vec<(u64, ObjectKind, u64, u64, u32)> {
            let m = ObjectMapper::new(g, 256).unwrap();
            m.objects(&[3, 4, 5])
                .unwrap()
                .map(|o| {
                    (
                        obj_id_fields(o.obj_id).0,
                        o.kind,
                        o.rank,
                        o.size,
                        o.chunk_index,
                    )
                })
                .collect()
        };
        use ObjectKind::{Kv, KvWithState, State};

        // per-request, combined: the last chunk carries the state, and
        // every chunk object holds its pages whether or not they hold a
        // snapshot, so all are one size.
        g.state_mode = StateMode::PerRequest;
        assert_eq!(
            rows(&g),
            [
                (3, Kv, 0, 1780, 0),
                (3, Kv, 1, 1780, 0),
                (4, Kv, 0, 1780, 1),
                (4, Kv, 1, 1780, 1),
                (5, KvWithState, 0, 1780, 2),
                (5, KvWithState, 1, 1780, 2),
            ]
        );

        // per-request, separate: the state objects follow the last chunk's
        // KV objects and share its index.
        g.state_layout = StateLayout::Separate;
        assert_eq!(
            rows(&g)[4..],
            [
                (5, Kv, 0, 1280, 2),
                (5, Kv, 1, 1280, 2),
                (5, State, 0, 500, 2),
                (5, State, 1, 500, 2),
            ]
        );

        // per-chunk, separate: every chunk has its state objects.
        g.state_mode = StateMode::PerChunk;
        let got = rows(&g);
        assert_eq!(got.len(), 12);
        for (i, chunk) in got.chunks(4).enumerate() {
            let c = 3 + i as u64;
            let i = i as u32;
            assert_eq!(
                chunk,
                [
                    (c, Kv, 0, 1280, i),
                    (c, Kv, 1, 1280, i),
                    (c, State, 0, 500, i),
                    (c, State, 1, 500, i),
                ]
            );
        }

        // per-chunk, combined: every chunk is KV with state.
        g.state_layout = StateLayout::Combined;
        let got = rows(&g);
        assert_eq!(got.len(), 6);
        assert!(got
            .iter()
            .all(|&(_, kind, _, size, _)| kind == KvWithState && size == 1780));
    }

    #[test]
    fn model_without_state_ignores_state_options() {
        let mut g = Geometry::new(ModelSizes::explicit(10, 0));
        g.state_mode = StateMode::PerChunk;
        g.state_layout = StateLayout::Separate;
        assert_eq!(
            ids_sizes(&g, 256, &[1, 2]),
            [
                (id(1, ObjectKind::Kv, 0), 2560),
                (id(2, ObjectKind::Kv, 0), 2560)
            ]
        );
    }

    #[test]
    fn sizes_and_ids_are_checked() {
        // 2^56 + 1 bytes per token: 256 tokens wraps in u64.
        let g = Geometry::new(ModelSizes::explicit(72_057_594_037_927_937, 0));
        let err = ObjectMapper::new(&g, 256).unwrap_err().to_string();
        assert!(err.contains("overflow"), "{err}");
        // State added to a chunk's KV.
        let g = Geometry::new(ModelSizes::explicit(1, u64::MAX - 10));
        let err = ObjectMapper::new(&g, 256).unwrap_err().to_string();
        assert!(err.contains("overflow"), "{err}");
        let g = Geometry::new(ModelSizes::explicit(1, 0));
        assert!(ObjectMapper::new(&g, 0).is_err());

        let m = ObjectMapper::new(&g, 256).unwrap();
        let err = m.objects(&[1, 1 << 48]).unwrap_err().to_string();
        assert!(err.contains("48 bits"), "{err}");
        assert!(m.objects(&[(1 << 48) - 1]).is_ok());
    }

    #[test]
    fn max_object_size() {
        let mut g = explicit_hybrid();
        assert_eq!(ObjectMapper::new(&g, 256).unwrap().max_object_size(), 3560);
        // Separate: KV and state are never in one object.
        g.state_layout = StateLayout::Separate;
        assert_eq!(ObjectMapper::new(&g, 256).unwrap().max_object_size(), 2560);
        assert_eq!(ObjectMapper::new(&g, 4).unwrap().max_object_size(), 1000);
        let g = Geometry::new(ModelSizes::explicit(10, 0));
        assert_eq!(ObjectMapper::new(&g, 256).unwrap().max_object_size(), 2560);
    }

    #[test]
    fn lookup_ids_follow_the_layout() {
        let mut g = explicit_hybrid();
        g.tp = 2;
        let m = ObjectMapper::new(&g, 256).unwrap();
        assert_eq!(
            m.lookup_ids(7, 1).unwrap(),
            LookupIds {
                object: id(7, ObjectKind::Kv, 1),
                state: None
            }
        );
        g.state_layout = StateLayout::Separate;
        let m = ObjectMapper::new(&g, 256).unwrap();
        assert_eq!(
            m.lookup_ids(7, 1).unwrap(),
            LookupIds {
                object: id(7, ObjectKind::Kv, 1),
                state: Some(id(7, ObjectKind::State, 1))
            }
        );
        assert!(m.lookup_ids(7, 2).is_err());
        assert!(m.lookup_ids(1 << 48, 0).is_err());
        // No recurrent state: no state id even with the separate layout.
        let mut g = Geometry::new(ModelSizes::explicit(10, 0));
        g.state_layout = StateLayout::Separate;
        let m = ObjectMapper::new(&g, 256).unwrap();
        assert_eq!(m.lookup_ids(7, 0).unwrap().state, None);
    }

    /// A consumer's store: the last write to each id.
    type Store = std::collections::HashMap<u64, KvObject>;

    /// Store every object a request writes whose key is absent
    /// (insert-if-absent, LMCache's MP store `reserve_write(..., "new")`).
    fn fill(store: &mut Store, m: &ObjectMapper, chunks: &[u64]) {
        for o in m.objects(chunks).unwrap() {
            store.entry(o.obj_id).or_insert(o);
        }
    }

    /// The documented reuse rule: the last chunk index through which every
    /// rank's object is present and, for a hybrid model, the stored object
    /// carries state.
    fn resume_through(store: &Store, m: &ObjectMapper, chunks: &[u64]) -> Option<usize> {
        let mut last = None;
        for (i, &c) in chunks.iter().enumerate() {
            let mut present = true;
            let mut resumable = true;
            for rank in 0..m.sharding().ranks {
                let ids = m.lookup_ids(c, rank).unwrap();
                let Some(obj) = store.get(&ids.object) else {
                    present = false;
                    break;
                };
                if m.has_state() {
                    resumable &= match ids.state {
                        Some(s) => store.contains_key(&s),
                        None => obj.kind.carries_state(),
                    };
                }
            }
            if !present {
                break;
            }
            if resumable {
                last = Some(i);
            }
        }
        last
    }

    /// A = [1, 2, 3] then B = [1, 2, 3, 4]: B finds all of A's chunks and
    /// can resume through A's last chunk (index 2) in every mode and layout.
    /// With B = [1, 2, 4], only per-chunk state lets it resume (at index 1).
    #[test]
    fn extending_request_reuses_the_prefix() {
        for mode in [StateMode::Steps, StateMode::PerRequest, StateMode::PerChunk] {
            for layout in [StateLayout::Combined, StateLayout::Separate] {
                let mut g = explicit_hybrid();
                g.tp = 2;
                g.state_mode = mode;
                g.state_layout = layout;
                let m = ObjectMapper::new(&g, 256).unwrap();
                let mut store = Store::new();
                fill(&mut store, &m, &[1, 2, 3]);
                let case = format!("{mode:?} {layout:?}");
                assert_eq!(resume_through(&store, &m, &[1, 2, 3, 4]), Some(2), "{case}");
                let diverging = resume_through(&store, &m, &[1, 2, 4]);
                match mode {
                    StateMode::Steps | StateMode::PerRequest => {
                        assert_eq!(diverging, None, "{case}")
                    }
                    StateMode::PerChunk => assert_eq!(diverging, Some(1), "{case}"),
                }
                // Under insert-if-absent B's fill adds only chunk 4, so A's
                // state-carrying object at chunk 3 is kept. Under
                // SET-from-miss it can be lost; see
                // set_from_miss_can_lose_a_snapshot.
                fill(&mut store, &m, &[1, 2, 3, 4]);
                assert_eq!(resume_through(&store, &m, &[1, 2, 3]), Some(2), "{case}");
            }
        }
        // Without recurrent state every present chunk is resumable.
        let g = Geometry::new(ModelSizes::explicit(10, 0));
        let m = ObjectMapper::new(&g, 256).unwrap();
        let mut store = Store::new();
        fill(&mut store, &m, &[1, 2, 3]);
        assert_eq!(resume_through(&store, &m, &[1, 2, 4]), Some(1));
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum WriteRule {
        /// Unconditional SET of the objects after the lookup's prefix hit
        /// (LMCache's remote backends).
        SetFromMiss,
        /// Write every object whose key is absent (LMCache's MP store).
        InsertIfAbsent,
    }

    /// Run one request against `store`: look up the prefix (a chunk counts
    /// only if every storing rank's object is present), find how many chunks
    /// can be reused (for a hybrid model, through the last chunk whose stored
    /// object carries state), then write under `rule`. Returns the reused
    /// chunk count.
    fn run(store: &mut Store, m: &ObjectMapper, chunks: &[u64], rule: WriteRule) -> usize {
        let mut prefix = 0;
        for &c in chunks {
            let all = (0..m.sharding().ranks)
                .all(|r| store.contains_key(&m.lookup_ids(c, r).unwrap().object));
            if !all {
                break;
            }
            prefix += 1;
        }
        let reused = resume_through(store, m, &chunks[..prefix]).map_or(0, |i| i + 1);
        for o in m.objects(chunks).unwrap() {
            match rule {
                WriteRule::SetFromMiss => {
                    if o.chunk_index as usize >= prefix {
                        store.insert(o.obj_id, o);
                    }
                }
                WriteRule::InsertIfAbsent => {
                    store.entry(o.obj_id).or_insert(o);
                }
            }
        }
        reused
    }

    fn hybrid(layout: StateLayout) -> ObjectMapper {
        let mut g = explicit_hybrid();
        g.tp = 2;
        g.state_layout = layout;
        ObjectMapper::new(&g, 256).unwrap()
    }

    /// A = [1, 2, 3]; chunk 2 is evicted; B = [1, 2, 3, 4] runs; then A
    /// again. Per-request state. Under SET-from-miss with the combined layout
    /// B's KV-only write of chunk 3 replaces A's state-carrying object, and
    /// A reuses nothing; under insert-if-absent A reuses all 3 chunks (768
    /// tokens). The separate layout keeps A's state object either way.
    #[test]
    fn set_from_miss_can_lose_a_snapshot() {
        for (layout, rule, want) in [
            (StateLayout::Combined, WriteRule::SetFromMiss, 0),
            (StateLayout::Combined, WriteRule::InsertIfAbsent, 3),
            (StateLayout::Separate, WriteRule::SetFromMiss, 3),
            (StateLayout::Separate, WriteRule::InsertIfAbsent, 3),
        ] {
            let m = hybrid(layout);
            let mut store = Store::new();
            assert_eq!(run(&mut store, &m, &[1, 2, 3], rule), 0);
            store.retain(|&id, _| obj_id_fields(id).0 != 2);
            assert_eq!(run(&mut store, &m, &[1, 2, 3, 4], rule), 0);
            assert_eq!(
                run(&mut store, &m, &[1, 2, 3], rule),
                want,
                "{layout:?} {rule:?}"
            );
        }
    }

    /// A = [1, 2, 3], then [1, 2] twice, per-request state. [1, 2] finds
    /// both chunks present but not resumable. Under SET-from-miss nothing
    /// past the prefix hit is written, so it never reuses anything. Under
    /// insert-if-absent the separate layout stores the state object at chunk
    /// 2 (its key is new), so the second [1, 2] reuses 2 chunks (512
    /// tokens); with the combined layout chunk 2's key already exists, so the
    /// snapshot is never stored.
    #[test]
    fn present_but_not_resumable_chunks() {
        for (layout, rule, want) in [
            (StateLayout::Combined, WriteRule::SetFromMiss, 0),
            (StateLayout::Combined, WriteRule::InsertIfAbsent, 0),
            (StateLayout::Separate, WriteRule::SetFromMiss, 0),
            (StateLayout::Separate, WriteRule::InsertIfAbsent, 2),
        ] {
            let m = hybrid(layout);
            let mut store = Store::new();
            run(&mut store, &m, &[1, 2, 3], rule);
            assert_eq!(run(&mut store, &m, &[1, 2], rule), 0, "{layout:?} {rule:?}");
            assert_eq!(
                run(&mut store, &m, &[1, 2], rule),
                want,
                "{layout:?} {rule:?}"
            );
        }
    }

    /// A chunk counts only if every storing rank's object is present.
    #[test]
    fn a_missing_rank_ends_the_prefix() {
        let m = hybrid(StateLayout::Combined);
        let mut store = Store::new();
        run(&mut store, &m, &[1, 2, 3], WriteRule::InsertIfAbsent);
        assert_eq!(
            run(&mut store, &m, &[1, 2, 3], WriteRule::InsertIfAbsent),
            3
        );
        store.remove(&obj_id(3, ObjectKind::Kv, 1).unwrap());
        // Chunk 3 is missing on rank 1, and chunks 1-2 carry no state.
        assert_eq!(run(&mut store, &m, &[1, 2, 3], WriteRule::SetFromMiss), 0);
        // MLA: one storing rank, so rank 1 is not a lookup rank.
        let mut g = Geometry::new(ModelSizes::explicit(12, 0));
        g.tp = 4;
        g.sizes.mla = true;
        let m = ObjectMapper::new(&g, 256).unwrap();
        assert!(m.lookup_ids(1, 0).is_ok());
        assert!(m.lookup_ids(1, 1).is_err());
    }

    /// Explicit hybrid sizes: a chunk is one block, and every chunk object
    /// holds the state bytes with the combined layout.
    #[test]
    fn combined_layout_writes_each_id_at_one_size() {
        let g = explicit_hybrid();
        let m = ObjectMapper::new(&g, 256).unwrap();
        let a: Vec<KvObject> = m.objects(&[1, 2, 3]).unwrap().collect();
        let b: Vec<KvObject> = m.objects(&[1, 2, 3, 4]).unwrap().collect();
        assert_eq!(a[2].obj_id, b[2].obj_id);
        assert_eq!((a[2].kind, a[2].size), (ObjectKind::KvWithState, 3560));
        assert_eq!((b[2].kind, b[2].size), (ObjectKind::Kv, 3560));
        assert_eq!(m.block_tokens(), Some(256));
        assert_eq!(m.state_size(), 1000);
    }

    /// `(chunk index, kind)` of the objects that carry a snapshot, once per
    /// chunk.
    fn snapshots(m: &ObjectMapper, chunks: &[u64], prefill: Prefill) -> Vec<u32> {
        let mut idx: Vec<u32> = m
            .objects_with(chunks, prefill)
            .unwrap()
            .filter(|o| o.kind.carries_state())
            .map(|o| o.chunk_index)
            .collect();
        idx.dedup();
        idx
    }

    /// Scheduler steps with explicit sizes (block = chunk = 256 tokens) and
    /// a 512-token budget: steps of 2 chunks from where the prefill starts,
    /// and one at the last block boundary of the prompt.
    #[test]
    fn steps_place_snapshots_at_step_ends() {
        let mut g = explicit_hybrid();
        g.max_num_batched_tokens = Some(512);
        let m = ObjectMapper::new(&g, 256).unwrap();
        let six = [1, 2, 3, 4, 5, 6];
        let p = |first_chunk, hit_chunks, prompt_tokens| Prefill {
            first_chunk,
            hit_chunks,
            prompt_tokens,
        };
        // 1536 tokens from 0: steps end at 512, 1024, 1536.
        assert_eq!(snapshots(&m, &six, p(0, 0, 0)), [1, 3, 5]);
        // A one-chunk hit: steps from 256 end at 768, 1280 and the last
        // boundary 1536; the hit chunk carries none.
        assert_eq!(snapshots(&m, &six, p(0, 1, 0)), [2, 4, 5]);
        // The same chunks as a suffix after 1 local chunk: prompt positions
        // shift by one chunk, steps from 256 again.
        assert_eq!(snapshots(&m, &six[1..], p(1, 0, 0)), [1, 3, 4]);
        // The prompt runs 300 tokens past the chunks listed, as for a
        // request counted in `input_beyond_blocks`: the last boundary is at
        // 1792, past the last chunk listed, so that chunk (ending at 1536)
        // has a snapshot only because a step ends there.
        assert_eq!(snapshots(&m, &six, p(0, 0, 1836)), [1, 3, 5]);
        assert_eq!(snapshots(&m, &six[..5], p(0, 0, 1536)), [1, 3]);
        // A 1000-token budget rounds down to 3 blocks (768): steps end at
        // 768 and 1536.
        g.max_num_batched_tokens = Some(1000);
        let m = ObjectMapper::new(&g, 256).unwrap();
        assert_eq!(snapshots(&m, &six, p(0, 0, 0)), [2, 5]);
        // The budget does not matter to the other modes.
        g.state_mode = StateMode::PerRequest;
        let m = ObjectMapper::new(&g, 256).unwrap();
        assert_eq!(snapshots(&m, &six, p(0, 1, 2000)), [5]);
    }

    /// LMCache refuses a step budget below one block.
    #[test]
    fn step_budget_below_a_block_is_an_error() {
        let mut g = explicit_hybrid();
        g.max_num_batched_tokens = Some(255);
        let err = ObjectMapper::new(&g, 256).unwrap_err().to_string();
        assert!(err.contains("max_num_batched_tokens 255"), "{err}");
        // Not checked for the other modes, nor without state.
        g.state_mode = StateMode::PerChunk;
        assert!(ObjectMapper::new(&g, 256).is_ok());
        let mut g = Geometry::new(ModelSizes::explicit(10, 0));
        g.max_num_batched_tokens = Some(1);
        assert!(ObjectMapper::new(&g, 256).is_ok());
    }

    /// With the separate layout a state object is written at each chunk
    /// with a snapshot, at the recurrent pages' size, and nowhere else.
    #[test]
    fn separate_state_objects_at_snapshots() {
        let mut g = explicit_hybrid();
        g.max_num_batched_tokens = Some(512);
        g.state_layout = StateLayout::Separate;
        let m = ObjectMapper::new(&g, 256).unwrap();
        let state: Vec<(u32, u64)> = m
            .objects(&[1, 2, 3, 4, 5])
            .unwrap()
            .filter(|o| o.kind == ObjectKind::State)
            .map(|o| (o.chunk_index, o.size))
            .collect();
        assert_eq!(state, [(1, 1000), (3, 1000), (4, 1000)]);
    }

    fn qwen3_next(tp: u64) -> Geometry {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/models/qwen3-next-80b-a3b.json");
        let mut g = Geometry::new(ModelSizes::from_config_file(path, None).unwrap());
        g.tp = tp;
        g
    }

    fn p(first_chunk: u64, hit_chunks: u64, prompt_tokens: u64) -> Prefill {
        Prefill {
            first_chunk,
            hit_chunks,
            prompt_tokens,
        }
    }

    /// Qwen3-Next-80B at tp 1: block 544, 1,088-token chunks (two blocks).
    /// A snapshot needs a step to end at a chunk's end, and the steps and
    /// the last boundary are counted in blocks, not chunks.
    #[test]
    fn steps_with_two_blocks_per_chunk() {
        let mut g = qwen3_next(1);
        g.max_num_batched_tokens = Some(8192);
        let m = ObjectMapper::new(&g, 1088).unwrap();
        assert_eq!(m.block_tokens(), Some(544));
        // 2,776 tokens: the 600-token tail holds a block, so the last
        // boundary is 2,720, inside the partial chunk; the one step of 15
        // blocks (8,160) does not end at 1,088 or 2,176. No snapshot.
        assert_eq!(snapshots(&m, &[1, 2], p(0, 0, 2 * 1088 + 600)), [0u32; 0]);
        // 2,276 tokens: the last boundary is 2,176, the end of chunk 1.
        assert_eq!(snapshots(&m, &[1, 2], p(0, 0, 2 * 1088 + 100)), [1]);
        // A 1,632-token budget is 3 blocks: steps end at 1,632, 3,264 and
        // the last boundary 4,352. Chunk ends are 1,088, 2,176, 3,264 and
        // 4,352, so chunks 2 and 3 carry snapshots.
        g.max_num_batched_tokens = Some(1632);
        let m = ObjectMapper::new(&g, 1088).unwrap();
        assert_eq!(snapshots(&m, &[1, 2, 3, 4], p(0, 0, 4 * 1088)), [2, 3]);
    }

    /// With no budget given, the budget is 2 x block - 1, every step is one
    /// block, and every chunk from the prefill's start to the prompt's last
    /// block boundary carries a snapshot: with one block per chunk (544)
    /// and with two (1,088), at tp 1 and at tp 4 (block 272).
    #[test]
    fn default_budget_snapshots_every_chunk() {
        let g = qwen3_next(1);
        assert_eq!(g.max_num_batched_tokens, None);
        let m = ObjectMapper::new(&g, 544).unwrap();
        assert_eq!(m.max_num_batched_tokens(), Some(1087));
        // Five chunks and a 300-token tail (no whole block).
        let five = [1, 2, 3, 4, 5];
        assert_eq!(
            snapshots(&m, &five, p(0, 0, 5 * 544 + 300)),
            [0, 1, 2, 3, 4]
        );
        // After a two-chunk hit, the rest.
        assert_eq!(snapshots(&m, &five, p(0, 2, 0)), [2, 3, 4]);

        let m = ObjectMapper::new(&g, 1088).unwrap();
        assert_eq!(m.max_num_batched_tokens(), Some(1087));
        // Three chunks and a 600-token tail: the last boundary (3,808) is in
        // the partial chunk, and every full chunk's end is a step end.
        assert_eq!(
            snapshots(&m, &[1, 2, 3], p(0, 0, 3 * 1088 + 600)),
            [0, 1, 2]
        );
        // A version 2 suffix after one local chunk.
        assert_eq!(snapshots(&m, &[2, 3], p(1, 0, 3 * 1088)), [0, 1]);

        let m = ObjectMapper::new(&qwen3_next(4), 544).unwrap();
        assert_eq!(m.block_tokens(), Some(272));
        assert_eq!(m.max_num_batched_tokens(), Some(543));
        assert_eq!(snapshots(&m, &[1, 2, 3], p(0, 0, 0)), [0, 1, 2]);

        // A budget given is used, and no budget is reported outside steps or
        // without recurrent state.
        let mut g = qwen3_next(1);
        g.max_num_batched_tokens = Some(8192);
        assert_eq!(
            ObjectMapper::new(&g, 544).unwrap().max_num_batched_tokens(),
            Some(8192)
        );
        g.state_mode = StateMode::PerChunk;
        assert_eq!(
            ObjectMapper::new(&g, 544).unwrap().max_num_batched_tokens(),
            None
        );
        let dense = Geometry::new(ModelSizes::explicit(10, 0));
        assert_eq!(
            ObjectMapper::new(&dense, 256)
                .unwrap()
                .max_num_batched_tokens(),
            None
        );
    }

    /// `Prefill::of` places a version 2 request's chunks after its local
    /// chunks, and the snapshots follow.
    #[test]
    fn prefill_of_a_filtered_request() {
        let mut r = crate::Request::new(0, 0, 4 * 544 + 100, 0, vec![3, 4]);
        r.local_chunks = 2;
        assert_eq!(Prefill::of(&r), p(2, 0, 4 * 544 + 100));
        // 3-block steps from prompt position 1,088 end at 2,720, past the
        // last boundary 2,176, which is the end of chunk index 1. Taken as
        // prompt chunks 0 and 1 instead, the chunks end at 544 and 1,088,
        // and neither is a step end (1,632) or the last boundary.
        let mut g = qwen3_next(1);
        g.max_num_batched_tokens = Some(1632);
        let m = ObjectMapper::new(&g, 544).unwrap();
        assert_eq!(snapshots(&m, &r.chunks, Prefill::of(&r)), [1]);
        assert_eq!(snapshots(&m, &r.chunks, p(0, 0, 4 * 544 + 100)), [0u32; 0]);
    }

    /// The default layout's sizes for Qwen3-Next-80B (worked in
    /// geometry's `lmcache_layout_by_hand`): a KV object per chunk and rank,
    /// and a state object of the recurrent pages.
    #[test]
    fn separate_layout_sizes_by_hand() {
        let sizes = |tp, chunk| -> Vec<(ObjectKind, u64)> {
            let g = qwen3_next(tp);
            assert_eq!(g.state_layout, StateLayout::Separate);
            let m = ObjectMapper::new(&g, chunk).unwrap();
            m.objects(&[1]).unwrap().map(|o| (o.kind, o.size)).collect()
        };
        use ObjectKind::{Kv, State};
        assert_eq!(sizes(1, 544), [(Kv, 13_369_344), (State, 39_794_688)]);
        assert_eq!(sizes(1, 1088), [(Kv, 26_738_688), (State, 39_794_688)]);
        let tp4 = sizes(4, 272);
        assert_eq!(tp4.len(), 8);
        assert!(tp4[..4].iter().all(|&o| o == (Kv, 3_342_336)));
        assert!(tp4[4..].iter().all(|&o| o == (State, 10_027_008)));
    }
}
