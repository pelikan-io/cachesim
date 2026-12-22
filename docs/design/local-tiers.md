# Local cache tiers in front of the remote KV store

Status: design, not implemented. Tracks GitHub issue #16 (task CACHESIM-56).

`convert -f mooncake` followed by `kv expand` sends every request's full-chunk
prefix to the remote store. A serving engine first serves what it can from
vLLM's GPU prefix cache and LMCache's local CPU (and optionally disk) backend.
This document records what the vLLM and LMCache source says those tiers do,
and proposes a filter stage that turns a request trace into the traffic that
reaches the remote store.

## Sources

| Name | Repository | Tag | Commit |
|------|------------|-----|--------|
| LMCache | github.com/LMCache/LMCache | `v0.5.5` | `05a013b29da78cf2321b9b46ec5039dde2fb0bb0` |
| vLLM | github.com/vllm-project/vllm | `v0.31.0` | `db9527a46873454610df6dbedf79a36d6bf1a7f6` |
| production-stack | github.com/vllm-project/production-stack | `vllm-stack-0.1.14` | `405a2fa79992754d31f754c31b1eabb7183a540e` |

LMCache v0.5.5 is the version the kvtrace crate is already checked against
(`crates/kvtrace/src/objects.rs`). vLLM v0.31.0 is the release the hybrid
geometry work in this repository was checked against. The pairing is
supported by vLLM's own connector: with `use_native` unset (the default) it
loads LMCache's implementation,
`vllm/distributed/kv_transfer/kv_connector/v1/lmcache_connector.py:88-103`:

```python
use_native = vllm_config.kv_transfer_config.get_from_extra_config(
    "use_native", False
)
...
from lmcache.integration.vllm.vllm_v1_adapter import (
    LMCacheConnectorV1Impl as LMCacheConnectorLatestImpl,
```

I read the two together; I did not run them together.

Citations below are `path:line` at the commit above, prefixed `LMCache`,
`vLLM` or `prod-stack`. LMCache paths start at `lmcache/`, vLLM paths at
`vllm/`, production-stack paths at `src/vllm_router/`.

### Scope

The answers cover LMCache's in-process connector: vLLM's `LMCacheConnectorV1`
calling `lmcache/integration/vllm/vllm_v1_adapter.py`, with storage backends
from `lmcache/v1/storage_backend/`. That is the path that reaches
`RemoteBackend` and the one the dense and MLA geometry in kvtrace describes.

LMCache's multiprocess connector (`lmcache_mp_connector.py`, with its L1/L2
managers under `lmcache/v1/distributed/`) is a separate implementation and is
not analysed here. kvtrace's docs already record that hybrid models need it
(`crates/kvtrace/src/objects.rs`, "Writes"). So nothing below applies to
hybrid models, and the filter proposed here should refuse hybrid geometry
until the MP path has been read (see "Decisions for the project owner").

## Answers

### 1. Lookup order

vLLM consults its own GPU prefix cache first, then asks the connector for
tokens beyond the block-aligned local hit. `vLLM v1/core/sched/scheduler.py:930-952`:

```python
if request.num_computed_tokens == 0:
    ...
    ) = self._get_local_prefix_cache_hit(request)
    # Get externally-cached tokens if using a KVConnector.
    if self.connector is not None:
        ...
        partial_tail = num_new_local_computed_tokens % self.block_size
        block_aligned_local = (
            num_new_local_computed_tokens - partial_tail
        )
        ext_tokens, load_kv_async = (
            self.connector.get_num_new_matched_tokens(
                request, block_aligned_local
            )
        )
```

LMCache ignores that offset when it looks up. It hashes and looks up every
token of the request, from position 0. `LMCache integration/vllm/vllm_v1_adapter.py:1407`
and `:1421-1425`:

```python
token_ids = request.all_token_ids
...
num_external_hit_tokens = self.lookup_client.lookup(
    token_ids,
    lookup_id=req_id,
    request_configs=request_configs,
)
```

The GPU hit is subtracted only afterwards, to size the load (`:1441`):

```python
need_to_allocate = num_external_hit_tokens - num_computed_tokens
```

The default lookup client (`LMCacheLookupClient`,
`LMCache v1/lookup_client/factory.py:79-87`) sends the hashes to every worker,
and each worker calls `LMCacheEngine.lookup` with `pin=True`
(`LMCache v1/lookup_client/lmcache_lookup_client.py:246-251`). The engine
asks the storage manager for the longest stored prefix
(`LMCache v1/cache_engine.py:1228-1230`). The storage manager walks the
backends in creation order and gives each backend only the keys left after
the previous backends' prefix hits. `LMCache v1/storage_backend/storage_manager.py:995-1008`:

```python
for backend_name, backend in self.get_active_storage_backends(
    search_range=search_range
):
    ...
    hit_chunks = backend.batched_contains(keys, pin_in_backend)
    if hit_chunks == 0:
        continue
    block_mapping[backend_name] = keys[:hit_chunks]
    total_hit_chunks += hit_chunks
    if total_hit_chunks == total_keys:
        break
    keys = keys[hit_chunks:]
```

With the default configuration, backends are created in this order:
LocalCPU, then LocalDisk, then remote
(`LMCache v1/storage_backend/__init__.py:145` "The hierarchy is fixed for
now"; LocalCPU at `:188`, LocalDisk at `:233`, remote at `:275` and `:302`). PD (`:138`, `:143`) comes before LocalCPU
when enabled, and P2P, NIXL, GDS and Maru come between disk and remote when
enabled; none is on by default.
`search_range` defaults to `retrieve_locations` (`LMCache v1/cache_engine.py:1179-1180`),
which defaults to `None`, meaning all backends (`LMCache v1/config.py:159-163`).

A remote `contains` is a network request: `RemoteBackend.contains` calls
`connection.exists` (`LMCache v1/storage_backend/remote_backend.py:173-181`).
Connectors without a batched form check key by key and stop at the first miss
(`LMCache v1/storage_backend/abstract_backend.py:288-293`). Connectors with a
batched form send all remaining keys in one request; Redis is one
(`LMCache v1/storage_backend/connector/redis_connector.py:164-177`):

```python
def batched_contains(self, keys: List[CacheEngineKey]) -> int:
    """Synchronous batched contains - checks consecutive prefix existence."""
    key_strs = [key.to_string() for key in keys]
    results = self.client.batch_exists_sync(key_strs)
```

The load then skips chunks the GPU already holds, rounded down to a whole
chunk. `LMCache integration/vllm/vllm_v1_adapter.py:814-820`:

```python
token_mask = torch.ones(len(tokens), dtype=torch.bool)
masked_token_count = (
    request.load_spec.vllm_cached_tokens
    // self._lmcache_chunk_size
    * self._lmcache_chunk_size
)
token_mask[:masked_token_count] = False
```

If the LMCache hit does not exceed the GPU hit, nothing is loaded
(`:1517-1518`, `if below_min_retrieve or need_to_allocate <= 0: return 0`;
`can_load` stays `False`, `:1573-1575`).

There is a second round of remote existence checks in one case. When the
lookup's hits span more than one backend (for example CPU and remote),
retrieve does not reuse the lookup's mapping and calls `get_block_mapping`,
which runs `batched_contains` over the backends again for the unmasked
chunks (`LMCache v1/cache_engine.py:1743-1751`,
`v1/storage_backend/storage_manager.py:1012-1040`).

Answer:

- The remote lookup covers the part of the prefix the local LMCache tiers
  (CPU, disk) do not hold, starting at the first chunk they miss. It does not
  start after the GPU hit.
- A GPU prefix-cache hit removes remote GETs only, for whole chunks inside
  the GPU hit. It removes no remote EXISTS requests.
- A local LMCache hit (CPU or disk) removes both the remote EXISTS requests
  and the remote GETs for the leading chunks it covers. When the local tiers
  hold the whole prefix, the remote is not asked at all (the `break` at
  `storage_manager.py:1006-1007`).
- A chunk held locally but after the first local miss does not help: the
  remote is asked for it, and if the remote misses it is stored again.

### 2. Store path

A request saves every full chunk after the LMCache lookup hit. The tracker's
saved count starts at the LMCache hit (`LMCache integration/vllm/vllm_v1_adapter.py:193`,
`num_saved_tokens=lmcache_cached_tokens`) and the save skips that many
leading tokens (`:326`, `skip_leading_tokens = tracker.num_saved_tokens`).
The LMCache hit includes chunks found in the remote, so the GPU hit does not
reduce what is saved: a chunk the GPU holds but LMCache does not is saved
again. Only full chunks are saved by default (`:555-560`, partial chunks are
discarded unless `save_unfull_chunk` is set; `LMCache v1/config.py:385-389`,
default `False`). Decode tokens are not saved by default
(`save_decode_cache`, `LMCache v1/config.py:126-130`, default `False`;
`vllm_v1_adapter.py:338`).

The engine allocates a CPU buffer per chunk and puts the batch with
`location=self.store_location` (`LMCache v1/cache_engine.py:499-514`,
`:564-568`); `store_location` defaults to `None` (`LMCache v1/config.py:164`).
With no location, the storage manager hands the batch to every backend.
`LMCache v1/storage_backend/storage_manager.py:412-431`:

```python
for backend_name, backend in self.storage_backends.items():
    if location and backend_name != location:
        continue
    ...
    backend.batched_submit_put_task(ks, objs, transfer_spec=transfer_spec)
```

Each backend then decides for itself:

- LocalCPU skips a key it holds and does not update its recency
  (`LMCache v1/storage_backend/local_cpu_backend.py:163-170`):

  ```python
  with self.cpu_lock:
      if key in self.hot_cache:
          return None
      memory_obj.ref_count_up()
      self.hot_cache[key] = memory_obj
      self.cache_policy.update_on_put(key)
  ```

  With `local_cpu = False` it stores nothing (`:202-203`).
- LocalDisk skips a key it holds and does update its recency
  (`LMCache v1/storage_backend/local_disk_backend.py:353-355`):

  ```python
  if key in self.dict:
      self.cache_policy.update_on_hit(key, self.dict)
      return None
  ```

- Remote does not check whether the store holds the key. Connectors with a
  batched put (Redis, Valkey and others) put every key they are given
  (`LMCache v1/storage_backend/remote_backend.py:300-334`). Connectors
  without one go key by key and skip only a key whose put from this worker
  is still in flight (`:335-339`, calling `submit_put_task`, `:248-249`).

Answer:

- Write-through: every chunk after the LMCache lookup hit goes to every
  configured backend.
- The remote write is not skipped because a local tier holds the chunk. It
  is skipped only for chunks inside the lookup hit, which covers chunks the
  remote reported present. A chunk the local tiers hold after the first local
  miss, and the remote lacks, is written to the remote again.
- When CPU memory cannot be allocated and nothing is evictable, the store
  stops and the rest of the batch goes to no backend
  (`LMCache v1/cache_engine.py:507-514`, "choosing to store only ... chunks").

### 3. Remote fetch written to the CPU tier

Yes. A batched get from any backend other than LocalCPU, PD or Maru is
written to LocalCPU. `LMCache v1/storage_backend/storage_manager.py:496-513`:

```python
if (
    backend_name not in ["LocalCPUBackend", "PDBackend", "MaruBackend"]
    and "LocalCPUBackend" in self.storage_backends
    and None not in memory_objs
):
    ...
    local_cpu_backend.batched_submit_put_task(keys, memory_objs_no_none)
```

This covers both remote and disk fetches. It does not write to disk.

Position in the eviction order: the write goes through the same
`submit_put_task` as a store (`local_cpu_backend.py:163-170`). A chunk not
yet in the CPU tier is added at the most-recent end (an `OrderedDict`
insertion; `LMCache v1/storage_backend/cache_policy/lru.py:27-28`, and
`update_on_put` does not move anything, `:53-58`). A chunk already in the CPU
tier is left where it is.

### 4. Eviction policy, unit and capacity of each tier

vLLM GPU prefix cache:

- Unit: a KV block of `block_size` tokens per KV-cache group. The default is
  16 (`vLLM config/cache.py:71`, `DEFAULT_BLOCK_SIZE: ClassVar[int] = 16`;
  applied at `:333-334`). An attention backend can raise it
  (`get_preferred_block_size`, e.g. `vLLM v1/attention/backends/flash_attn.py:368-375`).
- Capacity: `num_blocks = available_memory // bytes_per_block`
  (`vLLM v1/core/kv_cache_utils.py:1771-1772`). Available memory comes from
  memory profiling against `gpu_memory_utilization` (default 0.92,
  `vLLM config/cache.py:103`), or from `kv_cache_memory_bytes`
  (`:247`) or `num_gpu_blocks_override` (`:136`). The profiling step is not
  something a trace replay can reproduce, so the filter takes the block
  count as a parameter.
- Prefix caching is on by default (`vLLM config/cache.py:142`).
- Policy: LRU over free blocks. A finished request's blocks are freed tail
  first (`vLLM v1/core/single_type_kv_cache_manager.py:588-589`, "Free blocks
  in reverse order so that the tail blocks are freed first"), cached blocks
  are appended to the free queue (`vLLM v1/core/block_pool.py:799-806`), and
  new blocks are taken from its head (`:684`), dropping their hash
  (`:690-692`). A hit removes the block from the free queue (`:767-769`). I
  found no option in `CacheConfig` that selects another policy.
- What is cached: full blocks of all finalized tokens, output tokens
  included (`vLLM v1/core/kv_cache_manager.py:608-612`, capped at
  `request.num_tokens`, which is `len(self._all_token_ids)`,
  `vLLM v1/request.py:295-296`).

LMCache CPU backend:

- Unit: one memory object per chunk, per worker (one per TP rank; each
  worker builds its own backends and the lookup takes the minimum over ranks,
  `LMCache v1/lookup_client/lmcache_lookup_client.py:146-158`).
- Capacity: `max_local_cpu_size` GB per worker, default 5.0
  (`LMCache v1/config.py:96`), converted with `1024**3`
  (`LMCache v1/storage_backend/local_cpu_backend.py:384`). The tier is used
  as a cache only when `local_cpu` is true, default `True`
  (`config.py:91-95`, `local_cpu_backend.py:65`). The same memory pool is
  also the staging buffer for disk and remote transfers; a remote backend
  configured through `remote_storage_plugins` asserts that it exists
  (`LMCache v1/storage_backend/__init__.py:259-264`).
- Eviction: on allocation failure, one candidate at a time
  (`local_cpu_backend.py:672-690`). Policy `cache_policy`, default `LRU`
  (`LMCache v1/config.py:401-405`); `LRU`, `LFU`, `FIFO` and `MRU` are
  accepted (`LMCache v1/storage_backend/cache_policy/__init__.py:13-18`).
  LRU candidates are taken oldest first, skipping objects that cannot be
  evicted (`lru.py:68-81`).
- Recency: a lookup hit is touched after the lookup, in reverse prefix order,
  so the request's first chunk ends most recent
  (`local_cpu_backend.py:137-142`, "flip the order of the keys in the
  request"; called from `LMCache v1/cache_engine.py:1247-1249` via
  `storage_manager.py:1042-1045`). A put of a new key is appended; a put of a
  held key changes nothing (answer 2).

LMCache local disk backend:

- Off by default: `local_disk` defaults to `None` and `max_local_disk_size`
  to 0.0 (`LMCache v1/config.py:103-107`, `:113`); the backend is created
  only if both are set (`LMCache v1/storage_backend/__init__.py:217-233`).
- Unit: one file per chunk. Capacity: `max_local_disk_size` GB per worker
  (`local_disk_backend.py:190`), accounted by each object's physical size
  (`:358`, `:386-421`).
- Policy: the same `cache_policy` setting (`local_disk_backend.py:134`).
  Lookup hits are touched in reverse order (`:236-241`), loads touch in
  prefix order (`:548-551`), and a put of a held key touches it (`:353-355`).

### 5. Block and chunk granularity

- vLLM matches whole blocks of `block_size` tokens (16 by default), longest
  run from the start (`vLLM v1/core/single_type_kv_cache_manager.py:797-804`).
  The hit is capped at `num_tokens - 1` tokens so the last token is
  recomputed (`vLLM v1/core/kv_cache_manager.py:289-300`). With a block size
  that is a multiple of a finer hash size (hybrid models), it can also match
  inside the first unmatched block (`single_type_kv_cache_manager.py:806-827`);
  for dense models the two sizes are equal and this does not apply
  (`:782-784`, `fine_grained` requires `alignment_tokens < block_size`).
- LMCache matches whole chunks of `chunk_size` tokens, default 256
  (`LMCache v1/config.py:90`). A partial last chunk is not hashed unless
  `save_unfull_chunk` is set (`LMCache v1/token_database.py:347-356`).
- The connector is given the GPU hit rounded down to a block
  (`vLLM v1/core/sched/scheduler.py:944-950`), and LMCache masks the GPU hit
  rounded down to a chunk (`vllm_v1_adapter.py:815-820`). So a GPU hit that
  ends inside a chunk does not stop LMCache from loading that whole chunk.
  If the LMCache hit is not longer than the GPU hit, nothing is loaded
  (`:1517-1518`).
- In chunk units, with `T = input_tokens` and `c = chunk_tokens`, the GPU
  hit that matters to LMCache is at most `floor((T - 1) / c)` chunks, because
  vLLM caps its hit at `T - 1` tokens and `c` is a multiple of the block
  size. When the full prompt is an exact number of chunks, the last chunk is
  always loaded or computed.

### 6. Pinning

- vLLM: a block in use by a running request has `ref_cnt > 0` and is not in
  the free queue (`vLLM v1/core/block_pool.py:765-769`). Only free-queue
  blocks are evicted (`:684-692`). So a running request's blocks, hit or
  newly computed, cannot be evicted.
- LMCache: the lookup pins the chunks it finds (`pin=True`,
  `lmcache_lookup_client.py:250`; `local_cpu_backend.py:127-135`). They are
  unpinned when the worker next saves (`vllm_v1_adapter.py:1137-1139`,
  `lookup_unpin`). An object can be evicted only when it is not pinned and
  has one reference (`LMCache v1/memory_management.py:893-898`). An object
  being written to disk holds an extra reference until the write finishes
  (`local_disk_backend.py:426`, released at `:712` after `write_file` at
  `:699`). I did not confirm the same for remote writes.

The trace gives arrival times and output lengths, not durations. The model
has to assume one of:

- Zero duration (proposed default): each request is served completely, in
  arrival order, before the next request on the same instance. Only the
  request's own chunks are pinned while it is served. All GPU and CPU
  capacity is available as cache between requests.
- A duration model: a request holds its GPU blocks for an estimated prefill
  plus `output_tokens` decode steps, and later arrivals see less free
  capacity. This needs prefill and per-token decode times, which the trace
  does not have.

### 7. Routing

The traces have no instance assignment, so the filter has to assign one.

vLLM's own data-parallel client balances by load, not by prefix: it picks
the engine with the lowest score, `max(client_count * inflight, waiting +
running)` plus a penalty for waiting requests when KV-cache usage is above
50%, rotating the start index to break ties
(`vLLM v1/engine/core_client.py:1589-1640`, score at `:1614` and `:1622`).

production-stack's router offers, among others:

- `roundrobin`: `endpoint_urls[idx % len(endpoint_urls)]`
  (`prod-stack routers/routing_logic.py:222-229`).
- `session`: a consistent-hash ring on a session id from the request;
  without one it falls back to QPS-based routing
  (`routing_logic.py:232-285`).
- `prefixaware` (`routing_logic.py:852-957`): a trie of xxhash64 digests of
  128-character chunks of the prompt text (`prod-stack prefix/hashtrie.py:37-57`).
  It finds the endpoints that share the longest prefix with the request
  (`hashtrie.py:86-104`), picks one at random, and inserts the prompt under
  the chosen endpoint:

  ```python
  selected_endpoint = random.choice(list(matched_endpoint))
  await self.hashtrie.insert(prompt, selected_endpoint)
  ```

  With no match, the candidate set is every available endpoint
  (`hashtrie.py:88`), so the choice is random among all of them. The class
  states that it ignores eviction ("we assume that there is no eviction of
  prefix cache", `routing_logic.py:857`). `--prefix-min-match-length`
  (default 0, `prod-stack parsers/parser.py:469-480`) sends short matches to
  the least-loaded endpoint instead.
- `kvaware` (`routing_logic.py:286-480`): asks LMCache's controller which
  instance holds the longest prefix, and falls back to the session ring when
  the match is short.

Minimum to model: round-robin (the baseline that spreads a prefix across all
instances), session affinity (the trace has `session_id`, which is null for
Mooncake traces), and prefix-aware routing in production-stack's form
applied to chunk ids instead of characters. `kvaware` needs the tier
contents of every instance; the filter has them, so it can be added later
without new inputs.

## Proposed design: the `kv tiers` filter

### What it computes

Input: a request trace, a local-tier configuration and a router. Output: a
request trace of what the remote store sees, with per-request counts of what
the local tiers served.

For request `i` routed to instance `k`, with full chunks `c[0..n)`:

- `G`: chunks the GPU tier of `k` holds as a prefix, capped at
  `floor((input_tokens - 1) / chunk_tokens)` and at `n` (answer 5).
- `Lc`: chunks the CPU tier holds as a prefix.
- `Ld`: chunks the disk tier holds as a prefix of `c[Lc..n)`, or of
  `c[0..n)` when `Lc = 0` (the `continue` in answer 1 means a backend with no
  hit leaves the next backend to start from the same key).
- `L = Lc + Ld`: chunks served locally; the remote is never asked about them.
- `g = max(0, min(G, n) - L)`: chunks after `L` that the GPU holds, so the
  engine will not load them from the remote even on a hit.

The remote sees `c[L..n)` in prefix order. With remote prefix hit `r` (which
only the remote's model can know): EXISTS on `c[L..L+r]` (per-key connector)
or one batched EXISTS over `c[L..n)`; GET on `c[L+g..L+r)`; PUT on
`c[L+r..n)`. When `L > 0`, `r > 0` and `r > g`, a second EXISTS round covers
`c[L+g..L+r)` (answer 1, `get_block_mapping`). That round starts at the
first unmasked chunk, so if the CPU tier happens to hold `c[G]` (a chunk
after its first miss), the CPU is credited and the remote is asked about
fewer keys; the filter does not model this. Apart from that case,
everything here is computable by a consumer from `(c[L..n), g, L > 0)` and its own remote state.

### Configuration

| Parameter | Meaning | Default | Origin of default |
|-----------|---------|---------|-------------------|
| `instances` | engine instances | 1 | none; deployment |
| `router` | `round-robin`, `session`, `prefix` | `round-robin` | none; deployment |
| `router_seed` | seed for `prefix` tie-breaks | 0 | needed for reproducibility |
| `gpu_chunks` | GPU prefix-cache capacity per instance, in chunks | required, 0 = off | vLLM capacity is set by profiling (answer 4) |
| `cpu_bytes` | LMCache CPU capacity per worker | 5 GiB | `max_local_cpu_size = 5.0` |
| `disk_bytes` | LMCache disk capacity per worker | 0 (off) | `max_local_disk_size = 0.0` |
| `policy` | CPU and disk policy | LRU | `cache_policy = "LRU"` |
| geometry | model, TP, as for `kv expand` | as `kv expand` | converts bytes to chunks |

The GPU capacity could also be given in tokens or blocks
(`num_gpu_blocks * block_size / chunk_tokens` chunks). Byte capacities are
converted with the per-rank chunk size from `kvtrace::Geometry`:
`floor(bytes / chunk_bytes_per_rank)`. All ranks of an instance hold the same
keys (the key includes the worker id, so each rank has its own copy of each
chunk's shard), so one rank's tier stands for the instance. For MLA with
`save_only_first_rank`, only the first rank stores; its capacity is the one
used.

The filter refuses `gpu_chunks` below the trace's `max_chunks` when the GPU
tier is on: vLLM cannot run a request whose prompt does not fit its KV cache.
It refuses hybrid geometry (Scope).

### State

Per instance:

- GPU tier: an ordered set of chunk ids, least recent first, at most
  `gpu_chunks` entries.
- CPU tier: an ordered set of chunk ids, least recent first, at most
  `cpu_chunks` entries.
- Disk tier: the same, `disk_chunks` entries.

Global:

- Router state: a round-robin counter, or a trie keyed on chunk ids mapping
  each node to the set of instances that were sent that prefix (production-
  stack's form, never evicted), or nothing for `session` (a hash of
  `session_id`; a null session falls back to round-robin).
- The set of chunk ids ever stored, which stands for the remote (see step 5
  and the approximations).

With LRU, each tier is a hash map plus an intrusive list: O(1) per chunk.
Memory is O(capacity) per tier plus O(distinct chunks) for the remote set.

### Steps for one request

Requests are processed in trace order (the reader enforces non-decreasing
timestamps). For request `c[0..n)` with `input_tokens = T`:

1. Route: choose instance `k`. For `prefix`, walk the trie along `c`, take
   the instances on the deepest node reached (all instances if none), pick
   one with the seeded RNG, and insert `c` under it.
2. GPU lookup: `G` = longest prefix of `c` in `k`'s GPU tier, capped at
   `min(n, floor((T - 1) / chunk_tokens))`.
3. Local LMCache lookup: `Lc` = longest prefix of `c` in the CPU tier. If
   `Lc > 0`, `Ld` = longest prefix of `c[Lc..n)` in the disk tier; if
   `Lc = 0`, `Ld` = longest prefix of `c` in the disk tier. `L = Lc + Ld`.
   Touch the CPU hits `c[0..Lc)` in reverse order (each moved to the
   most-recent end, so `c[0]` ends most recent); the same for disk hits.
4. Remote assumption: `r` = longest prefix of `c[L..n)` in the ever-stored
   set (an unbounded remote).
5. Loads: for each chunk in `c[max(Lc, G)..L+r)`: if it came from disk
   (index below `L`), touch it in the disk tier in prefix order; insert it
   into the CPU tier if absent (answer 3). If `L + r <= G`, nothing is loaded
   (answer 1).
6. Stores: for each chunk in `c[L+r..n)` in prefix order: insert into the
   CPU tier if absent; insert into the disk tier if absent, otherwise touch
   it; add it to the ever-stored set.
7. Evictions in steps 5 and 6 remove the least recent entry that is not one
   of this request's lookup hits from step 3 (pinned until the save,
   answer 6). LMCache unpins before the save starts
   (`vllm_v1_adapter.py:1137-1139`), so during step 6 the hits are
   evictable; step 7 applies the pin during step 5 only.
8. GPU update: remove `c[0..n)` from the GPU tier where present, evict least
   recent entries until `n` slots are free, then append `c[n-1], ..., c[0]`,
   so `c[0]` is most recent and `c[n-1]` is the next of this request to go
   (answer 4: tail-first free order).
9. Emit the request with `chunks = c[L..n)`, `local_chunks = L`,
   `gpu_chunks = g = max(0, G - L)`, and `instance = k`.

Under the unbounded-remote assumption, steps 5 and 6 together insert
`c[max(Lc, G)..n)` into the CPU tier, and `r >= g` always holds (the GPU only
holds chunks that were stored when computed).

### Output format

The existing format (`crates/kvtrace/src/format.rs`) has `timestamp`,
`req_id`, `input_tokens`, `output_tokens`, `chunks` and `session_id`. The
reader looks columns up by name (`format.rs` `Columns::from_batch`) and
ignores others, and it refuses any `kvtrace.version` other than `"1"`.

Proposed: write the trimmed suffix `c[L..n)` in `chunks`, and add three
non-null columns: `local_chunks: u32` (`L`), `gpu_chunks: u32` (`g`) and
`instance: u32`. Record the configuration in footer metadata under
`kvtrace.tiers.*`. A trace without these columns reads as all zeros and
instance 0, so an unfiltered trace is a filtered trace with all tiers off.

How each consumer uses it:

- `kv expand` then `cachesim simulate`: `kv expand` already maps whatever is
  in `chunks`, so the remote-visible rows come out without changes. Every
  row stays a GET with fill on miss, which matches the remote's EXISTS-then-
  PUT sequence on a miss. On a hit inside the first `g` chunks, the real
  engine does not load the object; a GET row counts its bytes as read. So
  byte-hit figures are overstated by those rows until `kv expand` marks them.
  Hit and miss counts are right, assuming the store's recency does not care
  whether a hit was an EXISTS or a GET (store-dependent; not settled here).
- cachecannon's replay depends on `kvtrace` only. It needs `chunks` and,
  to skip GETs, `gpu_chunks`. It does not need `cachetrace`. If it ignores
  the new columns, its EXISTS and PUT sets are still right; only GETs inside
  the GPU region are added.
- Chunk ids do not depend on position, so trimming does not change object
  ids. kvtrace's per-request state snapshot stays at the last chunk, which
  trimming keeps unless it removes the whole request. A request served
  entirely locally is written with an empty `chunks` list, so request counts
  and timestamps are preserved.

Alternative: keep the full `chunks` and add only the counts. Consumers that
ignore the new columns would then overstate the remote traffic exactly as
today, with no sign that the file was filtered. Trimming makes the default
behaviour of an old reader closer to the truth. This is decision D1 below.

### Where the code lives

`kvtrace`. The filter is request-level, needs `Geometry` for byte capacities,
and needs nothing from `cachetrace`, so it can live in kvtrace without
breaking the rule that kvtrace must not depend on cachetrace. It needs only
`std`, so it builds with `--no-default-features`. Putting it there also lets
cachecannon run the filter in-process on a request stream without writing a
file.

- `crates/kvtrace/src/tiers.rs`: tier and router state, the per-request step
  (`LocalTiers::serve(&Request) -> Served`), no I/O.
- `crates/kvtrace/src/format.rs`: the new columns and metadata keys.
- `crates/kvtrace/src/tiers.rs` or a small `filter.rs`: reader-to-writer
  driver using `output::plan_output`.
- `crates/cachesim/src/main.rs`: `cachesim kv tiers` subcommand.
- `crates/cachesim/src/kv.rs`: `expand_to_parquet` reads `gpu_chunks` if the
  marking of GPU-region rows is wanted (task T6).

A new `kvtrace::Error` variant (for example an invalid tier configuration)
needs its arm in the `From` impls in `crates/cachesim/src/lib.rs`.

### Approximations and the direction of their error

"Remote traffic" means EXISTS, GET and PUT counts at the remote store.

| # | Approximation | Effect | Direction |
|---|---------------|--------|-----------|
| A1 | Zero request duration: no concurrent requests, no blocks held by running requests | GPU and CPU have more free capacity than in reality; a request can hit chunks a concurrent earlier request has not stored yet | local hits overstated, remote traffic understated |
| A2 | Output (decode) tokens not added to the GPU tier, though vLLM caches them (answer 4) | GPU capacity effectively larger | GPU hits overstated, remote GETs understated; EXISTS and PUT unaffected |
| A3 | GPU tier in whole chunks, not 16-token blocks; tokens after the last full chunk not counted | GPU holds slightly more chunks; a chunk with some tail blocks evicted counts as fully present until evicted | remote GETs slightly understated |
| A4 | Byte capacity divided by chunk size, ignoring allocator alignment and the CPU pool's use as a staging buffer | CPU and disk hold more chunks | remote traffic understated |
| A5 | Unbounded remote for steps 4 to 6 | when a finite remote has evicted a chunk the engine re-stores it into CPU and disk; the filter does not | local hits understated, remote traffic overstated |
| A6 | Store truncation when one save batch exceeds CPU capacity not modelled (answer 2) | the filter stores every chunk | remote PUTs overstated for such requests; the filter should count them |
| A7 | `prefix` router on 256-token chunk ids instead of 128-character text chunks | coarser matching | not known; likely small |
| A8 | One tier state per instance for all TP ranks; lookup minimum over ranks not modelled | ranks would diverge only with per-rank failures or MLA first-rank storage | none expected for dense; MLA uses first-rank capacity |
| A9 | Second-round EXISTS (answer 1) left to consumers | the filter output carries what is needed | none if consumers apply it; EXISTS understated if they do not |
| A10 | Mooncake partial-last-block ids (existing, see README) | prefix reuse undercounted in the input | local and remote hits understated equally |

A1 and A4 push the same way and are likely the largest. A5 pushes the other
way. The result is neither an upper nor a lower bound on remote traffic; the
validation runs should report the A1 and A5 sensitivities separately
(decisions D3 and D4).

PUTs: with write-through and an unbounded remote, a chunk is PUT exactly when
it is first seen, whatever the local tiers hold. Local tiers change the PUT
count only through a finite remote: a chunk held locally is never re-PUT
after the remote evicts it, because it is inside the lookup hit.

### Validation

Control (no change): all local tiers at zero capacity. This is
`enable_prefix_caching = False` and `local_cpu = False` with no disk; the CPU
pool still exists as a staging buffer (answer 4) but caches nothing. The
filter must emit every request with `chunks` equal to the input,
`local_chunks = 0`, `gpu_chunks = 0`, and `instance` from the router; and
`kv expand` of the output must produce the same rows as `kv expand` of the
input. This must hold for every router and every instance count.

Second control: GPU tier on, CPU and disk off. Answer 1 predicts that
`chunks` and `local_chunks` are unchanged from the input and only
`gpu_chunks` moves. If `chunks` changes, the implementation has the GPU
removing EXISTS traffic, which LMCache does not do.

Third control: `instances = 1` with each router gives identical output.

Worked example. One instance, `chunk_tokens = 256`, GPU 4 chunks, CPU 4
chunks, disk off, LRU, unbounded remote. Tier lists are written least recent
first. "Remote" columns are what a consumer replaying the output against an
unbounded remote with a per-key connector would issue.

| Req | chunks | T | G | Lc | out `chunks` | L | g | EXISTS | GET | PUT |
|-----|--------|---|---|----|--------------|---|---|--------|-----|-----|
| R1 | 1,2,3 | 778 | 0 | 0 | 1,2,3 | 0 | 0 | 1 | 0 | 3 |
| R2 | 4,5 | 522 | 0 | 0 | 4,5 | 0 | 0 | 1 | 0 | 2 |
| R3 | 1,2,3,6 | 1034 | 2 | 0 | 1,2,3,6 | 0 | 2 | 4 | 1 | 1 |
| R4 | 4,5,8 | 778 | 0 | 2 | 8 | 2 | 0 | 1 | 0 | 1 |
| R5 | 4,5 | 512 | 1 | 2 | (empty) | 2 | 0 | 0 | 0 | 0 |

State after each request:

- R1: nothing held. Store 1,2,3. CPU [1,2,3]. GPU [3,2,1].
- R2: 4 is not in the GPU or CPU. Store 4,5. CPU inserts 4, then 5 evicts 1:
  [2,3,4,5]. GPU needs 2 slots and has 1 free, so 3 is evicted; then 5,4 are
  appended: [2,1,5,4].
- R3: GPU holds 1,2, not 3: `G = 2` (cap `floor(1033/256) = 4`). CPU lacks
  1: `Lc = 0`, so the remote is asked about all four chunks; 1,2,3 hit, 6
  misses (4 EXISTS). The GPU covers 1,2, so only 3 is loaded (1 GET). 6 is
  PUT. CPU inserts `c[max(0,2)..4)` = 3,6: 3 is held, so nothing moves; 6
  evicts the least recent, 2: [3,4,5,6]. GPU: 1,2 are in use; 3,6 need 2 slots, so 5,4
  are evicted; then 6,3,2,1 are appended: [6,3,2,1].
- R4: GPU lacks 4: `G = 0`. CPU holds 4,5, not 8: `Lc = 2`. The remote is
  asked about 8 only (1 EXISTS, miss), 4,5 come from the CPU, 8 is PUT. CPU
  touches 5 then 4: [3,6,5,4]; 8 evicts 3: [6,5,4,8]. GPU evicts 6,3,2 and
  appends 8,5,4: [1,8,5,4].
- R5: GPU holds 4,5, but `T = 512` caps `G` at `floor(511/256) = 1`. CPU
  holds 4,5: `L = 2 = n`, so the remote is not asked and nothing is stored.
  CPU touches 5 then 4: [6,8,5,4]. GPU order is unchanged: [1,8,5,4].

Totals with the filter: EXISTS 7, GET 1, PUT 7, `kv expand` rows 10.
The control (same trace, all tiers off): R1 1/0/3, R2 1/0/2, R3 4/3/1,
R4 3/2/1 (4,5 hit, 8 misses), R5 2/2/0 (LMCache hit 512 = `T`, GPU 0, so both
chunks load). Totals EXISTS 11, GET 7, PUT 7, `kv expand` rows 14. PUT is the
same in both, as the PUT paragraph above predicts for an unbounded remote.

This example should be a unit test of `LocalTiers::serve`, asserting
`(chunks, L, g)` per request and the tier contents after each request.

Real-trace check: on the Mooncake conversation trace with Qwen3-8B at TP 1,
sweep `cpu_bytes` over 0, 1, 5 and 20 GiB with the GPU off. Prediction:
`local_chunks` total rises with capacity and the 0 GiB point equals the
control. A flat curve means the tier is not being consulted, not that it has
no effect; check the counters before interpreting it.

## Implementation tasks

Each is reviewable alone, in this order.

- T1 `kvtrace::tiers`: an LRU chunk tier (insert-if-absent without refresh,
  touch, reverse-order touch, pin set during a step, eviction that skips
  pinned) and the GPU tier's append-in-reverse update. Unit tests only.
- T2 `kvtrace::tiers`: `LocalTiers` for one instance and the per-request
  step (steps 2 to 9), with the worked example and both tier-off controls as
  tests. Refuses hybrid geometry and a GPU smaller than `max_chunks`.
- T3 Routers: round-robin, session (null falls back to round-robin), and
  prefix trie on chunk ids with a seeded RNG; the `instances = 1` control.
- T4 Format: `local_chunks`, `gpu_chunks`, `instance` columns and
  `kvtrace.tiers.*` metadata; reader defaults for files without them;
  round-trip tests and a pyarrow-written fixture without the columns. Owner
  decision D1 and D2 first.
- T5 Driver and CLI: `filter_to_parquet` in kvtrace using `plan_output`;
  `cachesim kv tiers` with the configuration flags; README section; a
  summary on stderr (requests, chunks in, chunks out, local and GPU counts,
  requests whose save would exceed the CPU, per A6).
- T6 `kv expand`: carry `gpu_chunks` so a consumer can tell GPU-region rows
  apart (decision D5), and document the GET-bytes overstatement until then.
- T7 Validation run on the Mooncake traces: control equality, the CPU sweep
  above, and the A1/A5 sensitivity; results recorded with commands.
- Follow-up outside this repository: cachecannon's replay reads
  `gpu_chunks` to skip GETs.
- Follow-up: read LMCache's multiprocess connector and L1/L2 managers for
  the same seven questions, then lift the hybrid refusal.

## Decisions for the project owner

D1. Output shape.

- (a) Trimmed `chunks` plus `local_chunks`, `gpu_chunks`, `instance`
  columns. Old readers get the right EXISTS and PUT sets. Recommended.
- (b) Full `chunks` plus the same columns. Old readers silently see the
  unfiltered traffic.
- (c) A separate per-request side file. No format change, but two files must
  be kept together.

D2. Format version.

- (a) Keep `kvtrace.version = "1"` and add the columns. Old readers (an
  older cachecannon) accept filtered files and ignore the counts.
  Recommended with D1(a), since what they then get is close to right.
- (b) Bump to `"2"`. Old readers refuse filtered files, so nobody consumes
  them unknowingly; every consumer must upgrade.

Either way `Request` gains fields, which breaks struct-literal construction
for downstream crates; kvtrace is 0.x, so that is a minor-version bump.

D3. Request duration.

- (a) Zero duration (A1). Simple and reproducible; overstates local hits.
  Recommended first, with A1 stated in the output metadata.
- (b) A duration model from `input_tokens` and `output_tokens` with given
  prefill and decode rates. Closer for the GPU tier; adds two parameters
  with no source in the trace.

D4. Remote model inside the filter.

- (a) Unbounded remote (A5). The filter output does not depend on the remote
  store being simulated. Recommended.
- (b) Couple the filter to a finite remote (an LRU of given size). More
  accurate for the disk tier and the GPU-region re-stores, but the output
  then depends on a remote configuration, which defeats replaying one
  filtered trace against several remotes.

D5. GET-bytes in `kv expand`.

- (a) Leave `kv expand` rows unchanged and document that hit bytes in the
  first `gpu_chunks` rows of a request are overstated. Recommended until a
  consumer needs the bytes.
- (b) Emit those rows with a distinct op (for example `Op::Gets` or a new
  marker) so `simulate` can count EXISTS-only hits; needs a simulator change.

D6. Capacity units on the CLI.

- (a) Bytes for CPU and disk (with the geometry), as LMCache configures
  them; GPU in tokens. Recommended: matches the deployment's own settings.
- (b) Chunks for every tier. No geometry needed, but every user has to
  convert.

D7. Default router.

- (a) `round-robin`. The most pessimistic for local reuse with more than one
  instance and needs no extra state. Recommended as the default; report
  `prefix` alongside.
- (b) `prefix`. Closer to a tuned deployment; depends on a seed and on a
  router this repository does not control.
