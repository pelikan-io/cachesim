# Local cache tiers in front of the remote KV store

Status: implemented, and run on the three public Mooncake traces; the results
are in `experiments/local-tiers/README.md`. `crates/kvtrace/src/tiers.rs`
has the tiers, steps 2 to 8 for one instance, the shared remote and
`Cluster` (steps 1 to 8); `crates/kvtrace/src/router.rs` has the routers;
`crates/kvtrace/src/filter.rs` has the file driver, which `cachesim kv tiers`
runs; `crates/kvtrace/src/format.rs` has format version 2; and `kv expand`
checks its geometry against a version 2 file's. Tracks GitHub issue #16.

`convert -f mooncake` followed by `kv expand` sends every request's full-chunk
prefix to the remote store. A serving engine first serves what it can from
vLLM's GPU prefix cache and LMCache's local CPU (and optionally disk) backend.
This document records what the vLLM and LMCache source says those tiers do,
and specifies a filter stage that turns a request trace into the requests
that reach the remote store.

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

The two were read together from source; they were not run together.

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
(`crates/kvtrace/src/objects.rs`, "Writes"). Nothing below applies to hybrid
models, and the filter refuses hybrid geometry.

The answers also assume four LMCache options are off. All four are off by
default:

| Option | Default | What changes when it is on |
|--------|---------|----------------------------|
| `use_layerwise` | `False` (`LMCache v1/config.py:121`) | A save skips each chunk a backend already holds (`LMCache v1/cache_engine.py:676-679`, `if self.storage_manager.contains(keys_multi_layer[0], ...): continue`). A load reads from one backend directly (`v1/storage_backend/storage_manager.py:517-541`, `backend.batched_get_non_blocking`), so fetched chunks are not written to the CPU tier. |
| `enable_async_loading` | `False` (`config.py:411`) | The lookup itself fetches every chunk it finds, `backend_keys = keys[:num_hit_keys]` (`storage_manager.py:757`), with no mask for chunks the GPU holds, and the per-backend completion callback does not write to the CPU tier (`storage_manager.py:554-555`, `# TODO(Jiayi): support write-back policy here` / `pass`). |
| `enable_blending` | `False` (`config.py:137`) | Not analysed. |
| `enable_pd` | `False` (`config.py:232`) | Adds a PD backend before LocalCPU (answer 1). Not analysed. |

The filter models none of these options.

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

LMCache's lookup does not use that offset. It hashes and looks up every token
of the request, from position 0. `LMCache integration/vllm/vllm_v1_adapter.py:1407`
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

The default lookup client is `LMCacheLookupClient`
(`LMCache v1/lookup_client/factory.py:79-87`). It sends the hashes to the
workers that run a lookup server, and each calls `LMCacheEngine.lookup` with
`pin=True` (`LMCache v1/lookup_client/lmcache_lookup_client.py:246-251`).
Which workers run one is set by `lookup_server_worker_ids`, default `None`
(`LMCache v1/config.py:478-482`): every worker, or worker 0 only for MLA
models (`config.py:912-918`, `return [0] if use_mla else list(range(world_size))`;
applied at `factory.py:122-127`). The engine asks the storage manager for the
longest stored prefix (`LMCache v1/cache_engine.py:1228-1230`). The storage
manager walks the backends in creation order and gives each backend only the
keys left after the previous backends' prefix hits.
`LMCache v1/storage_backend/storage_manager.py:995-1008`:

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
now"; LocalCPU at `:188`, LocalDisk at `:233`, remote at `:275` and `:302`).
When enabled, PD (`:138`, `:143`) comes before LocalCPU, P2P (`:192`) and
NIXL (`:205`) come between LocalCPU and LocalDisk, and GDS (`:236`) and Maru
(`:255`) come between LocalDisk and remote. None is on by default.
`search_range` defaults to `retrieve_locations` (`LMCache v1/cache_engine.py:1179-1180`),
which defaults to `None`, meaning all backends (`LMCache v1/config.py:159-163`).

A remote `contains` is a network request: `RemoteBackend.contains` calls
`connection.exists` (`LMCache v1/storage_backend/remote_backend.py:173-181`).
`RemoteBackend.batched_contains` uses the connector's batched form only when
the connector reports one (`remote_backend.py:197-204`); otherwise it falls
back to the base class, which checks key by key and stops at the first miss
(`LMCache v1/storage_backend/abstract_backend.py:288-293`). The base connector
reports none (`v1/storage_backend/connector/base_connector.py:372-376`,
`return False`).

Of the Redis connectors, only `RESPConnector` has a batched EXISTS. It serves
`resp://` URLs (`connector/redis_adapter.py:22-29`) and is defined at
`connector/redis_connector.py:38`; its batched form is at `:164-177`:

```python
def support_batched_contains(self) -> bool:
    return True

def batched_contains(self, keys: List[CacheEngineKey]) -> int:
    """Synchronous batched contains - checks consecutive prefix existence."""
    key_strs = [key.to_string() for key in keys]
    results = self.client.batch_exists_sync(key_strs)
```

`RedisConnector` (`redis://`, `rediss://`, `unix://`; `redis_adapter.py:80-83`,
class at `redis_connector.py:238`), `RedisSentinelConnector`
(`redis-sentinel://`, `:452`) and `RedisClusterConnector`
(`redis-cluster://`, `:599`) do not override `support_batched_contains`, so
they check key by key. Other connectors that report a batched EXISTS are
Valkey (`connector/valkey_connector.py:331-333`), Bigtable
(`bigtable_connector.py:1137-1138`) and HF bucket
(`hfbucket_connector.py:405-407`); 3FS overrides it to return `False`
(`hf3fs_connector.py:270-271`). The connector returned to the backend is
wrapped in `InstrumentedRemoteConnector` (`connector/__init__.py:423`), which
forwards both calls (`instrumented_connector.py:204-208`).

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
- A chunk held locally but after the first local miss is not served locally:
  the remote is asked for it, and if the remote misses it is stored again.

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

A save is one `store` call per request per scheduler step
(`vllm_v1_adapter.py:1137-1139`, the loop over `connector_metadata.requests`,
then the store with `store_mask[:skip_leading_tokens] = False` at `:1166-1183`).
With chunked prefill, one step computes at most the step's token budget of a
request's prompt; the save can cover more (answer 2, "Store truncation"
below).

The engine allocates a CPU buffer for every chunk of the call before any put,
and stops at the first allocation that fails
(`LMCache v1/cache_engine.py:485-514`):

```python
memory_obj = self.storage_manager.allocate(
    ...
)
if memory_obj is None:
    logger.warning(
        "Local cpu memory under pressure so"
        " choosing to store only "
        " %d total chunks of KV cache.",
        len(memory_objs),
    )
    break
```

It then puts the chunks it allocated with `location=self.store_location`
(`cache_engine.py:564-568`); `store_location` defaults to `None`
(`LMCache v1/config.py:164`). With no location, the storage manager hands the
batch to every backend. `LMCache v1/storage_backend/storage_manager.py:412-431`:

```python
for backend_name, backend in self.storage_backends.items():
    if location and backend_name != location:
        continue
    ...
    backend.batched_submit_put_task(ks, objs, transfer_spec=transfer_spec)
```

Each backend's put handles a key it already holds as follows:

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

- Remote does not check whether the store holds the key. When the connector
  has a batched put, every key given is put in one batch
  (`LMCache v1/storage_backend/remote_backend.py:300-334`). The connectors
  for `resp://`, `redis://` and `redis-cluster://` have one
  (`connector/redis_connector.py:108`, `:339`, `:718`); `redis-sentinel://`
  does not override `support_batched_put`, and the base connector reports
  none (`base_connector.py:261-267`). Without a batched put the backend goes
  key by key and skips only a key whose put from this worker is still in
  flight (`remote_backend.py:335-339`, calling `submit_put_task`, `:248-249`).

Store truncation. Buffers allocated for the current call are not in the CPU
cache yet, so they cannot be evicted to make room for the rest of the call.
A call therefore stores everything only if its chunk count is at most the
CPU tier's capacity in chunks less the entries that cannot be evicted. A
call covers the chunks from the saved count, which is the LMCache hit on the
request's first step, to the tokens scheduled so far
(`LMCache integration/vllm/vllm_v1_adapter.py:1641-1644`). The newly computed
part is bounded by the scheduler's per-step token budget,
`max_num_scheduled_tokens`, which defaults to `max_num_batched_tokens`
(`vLLM v1/core/sched/scheduler.py:132-136`, used at `:582`). Its defaults
(`vLLM engine/arg_utils.py:2855-2920`) are, for the OpenAI server and the
`LLM` class: 16384 and 16384 on GPUs with at least 160 GiB; 8192 and 16384
on other GPUs with at least 70 GiB that are not A100; 2048 and 8192
otherwise. `--performance-mode throughput` doubles them (`:3064-3067`).
Chunked prefill is on by default for decoder generation models
(`arg_utils.py:2925-2929`); with it off, the budget is raised to at least
`max_model_len` (`:3071-3080`).

Worked against Qwen3-8B at TP 1 with the default CPU tier: a chunk of 256
tokens is `2 × 36 layers × 8 KV heads × 128 × 2 bytes × 256 = 37,748,736`
bytes, so 5 GiB holds `floor(5 × 1024³ / 37,748,736) = 142` chunks. The
largest default budget is 16384 tokens per step, which completes at most
`floor((255 + 16384) / 256) = 64` chunks of one request in one step (the
saved count is chunk-aligned, so up to 255 tokens from the previous step
carry over). Throughput mode gives 128. Both are below 142, so a step that
stores only newly computed chunks fits when nothing else holds CPU buffers.

Truncation is still reachable at default settings:

- Chunks of earlier steps cannot be evicted while their remote or disk
  writes are in flight (answer 6). With two 64-chunk steps in flight, a third
  step has room for 14 chunks.
- Lookup hits of other requests stay pinned until those requests save
  (answer 6).
- A store also covers chunks the GPU holds and LMCache does not, which the
  step budget does not bound.

A smaller CPU tier, a larger per-rank chunk, or chunked prefill off makes it
reachable without any of these.

Loads are not bounded by the step budget. A load that needs a buffer when no
entry can be evicted waits and retries without a limit
(`LMCache v1/storage_backend/local_cpu_backend.py:668-717`, with `busy_loop`,
the default at `:631`).

Answer:

- Write-through: every chunk after the LMCache lookup hit goes to every
  configured backend.
- The remote write is not skipped because a local tier holds the chunk. It
  is skipped only for chunks inside the lookup hit, which covers chunks the
  remote reported present. A chunk the local tiers hold after the first local
  miss, and the remote lacks, is written to the remote again.
- When one call needs more CPU buffers than can be freed, LMCache keeps the
  first chunks of the call and sends the rest to no backend, remote included.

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
  (`:247`) or `num_gpu_blocks_override` (`:136`). A trace replay cannot
  reproduce the profiling step, so the filter takes the capacity as a
  parameter.
- Prefix caching is on by default (`vLLM config/cache.py:142`).
- Policy: LRU over free blocks. A finished request's blocks are freed tail
  first (`vLLM v1/core/single_type_kv_cache_manager.py:588-589`, "Free blocks
  in reverse order so that the tail blocks are freed first"), cached blocks
  are appended to the free queue (`vLLM v1/core/block_pool.py:799-806`), and
  new blocks are taken from its head (`:684`), dropping their hash
  (`:690-692`). A hit removes the block from the free queue (`:767-769`).
  `CacheConfig` has no field that selects another policy.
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
- LMCache: the lookup pins the chunks it finds, in the backend that reports
  the hit (`pin=True`, `lmcache_lookup_client.py:250`; the CPU pins in its
  own `contains`, `local_cpu_backend.py:127-135`; the disk in its own,
  `local_disk_backend.py:226-234`). They are unpinned when the worker next
  saves (`vllm_v1_adapter.py:1137-1139`, `lookup_unpin`). An object can be
  evicted only when it is not pinned and has one reference
  (`LMCache v1/memory_management.py:893-898`). An object being written to
  disk holds an extra reference until the write finishes
  (`local_disk_backend.py:426`, released at `:712` after `write_file` at
  `:699`).
- Remote writes also hold a reference until the put ends. With the default
  serde, `remote_serde = "naive"` (`LMCache v1/config.py:119`), the
  serializer returns the same object with its count raised
  (`v1/storage_backend/naive_serde/naive_serde.py:11-13`), and the
  instrumented connector lowers it after the put, single
  (`connector/instrumented_connector.py:32-34`) or batched (`:187-189`).

The trace gives arrival times and output lengths, not durations. The filter
assumes zero duration: each request is served completely, in arrival order,
before the next request on the same instance. Only the request's own lookup
hits are pinned while it is served, and all GPU and CPU capacity is
available as cache between requests. Puts in flight are not modelled. The
output metadata records this (`kvtrace.tiers.duration = "zero"`).

### 7. Routing

The traces have no instance assignment, so the filter assigns one.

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
  comment says it does not model eviction ("we assume that there is no
  eviction of prefix cache", `routing_logic.py:857`).
  `--prefix-min-match-length` (default 0, `prod-stack parsers/parser.py:469-480`)
  sends short matches to the least-loaded endpoint instead.
- `kvaware` (`routing_logic.py:286-480`): asks LMCache's controller which
  instance holds the longest prefix, and falls back to the session ring when
  the match is short.

Minimum to model: round-robin (a prefix is spread across all instances),
session affinity (the trace has `session_id`, which is null for Mooncake
traces), and prefix-aware routing in production-stack's form applied to chunk
ids instead of characters. `kvaware` needs the tier contents of every
instance; the filter has them, so `kvaware` can be added later without new
inputs.

## Design: the `kv tiers` filter

### What it computes

Input: a request trace, a local-tier configuration and a router. Output: a
request trace of the requests that reach the remote store, with per-request
counts of what the local tiers served.

For request `i` routed to instance `k`, with full chunks `c[0..n)`:

- `G`: chunks the GPU tier of `k` holds as a prefix, capped at
  `floor((input_tokens - 1) / chunk_tokens)` and at `n` (answer 5).
- `Lc`: chunks the CPU tier holds as a prefix.
- `Ld`: chunks the disk tier holds as a prefix of `c[Lc..n)` (when `Lc = 0`
  this is `c[0..n)`: the `continue` in answer 1 makes a backend with no hit
  leave the next backend to start from the same key).
- `L = Lc + Ld`: chunks served locally; the remote is not asked about them.
- `g = max(0, G - L)`: chunks after `L` that the GPU holds; the engine does
  not load them from the remote even when the remote holds them.

The remote is asked about `c[L..n)` in prefix order. Let `r` be the remote's
prefix hit on `c[L..n)`, which depends on the remote store's contents. Then:

- EXISTS: a per-key connector checks the first `min(r + 1, n - L)` chunks of
  `c[L..n)`; a batched connector sends one request over `c[L..n)`. When
  `L = n` there is none.
- GET: `c[L+g..L+r)`, empty when `r <= g`.
- PUT: `c[L+r..n)`.
- Second EXISTS round: when `L > 0` and `r > g`, over `c[L+g..L+r)`
  (answer 1, `get_block_mapping`). That round starts at the first unmasked
  chunk, `c[G]`. When `G >= L` and the CPU tier holds `c[G]` (a chunk after
  its first miss), the CPU serves it and the remote is asked about fewer
  keys; the filter does not model this.

Apart from that case, a consumer computes all four from `c[L..n)`, `g`,
whether `L > 0`, and its own remote state.

### Configuration

| Parameter | Meaning | Default | Origin of default |
|-----------|---------|---------|-------------------|
| `instances` | engine instances | 1 | none; deployment |
| `router` | `round-robin`, `session`, `prefix` | `round-robin` | none; deployment |
| `router_seed` | seed for `prefix` tie-breaks | 0 | needed for reproducibility |
| `gpu_capacity_tokens` | GPU prefix-cache capacity per instance, in tokens | required; 0 = off | vLLM capacity is set by profiling (answer 4) |
| `cpu_bytes` | LMCache CPU capacity per worker | 5 GiB | `max_local_cpu_size = 5.0` |
| `disk_bytes` | LMCache disk capacity per worker | 0 (off) | `max_local_disk_size = 0.0` |
| `policy` | CPU and disk eviction policy | `LRU` (the only value in the first version) | `cache_policy = "LRU"` |
| geometry | model, TP, as for `kv expand` | as `kv expand` | converts bytes to chunks |

The GPU capacity in chunks is `gpu_chunks = floor(gpu_capacity_tokens /
chunk_tokens)`; a vLLM deployment's value is `num_gpu_blocks × block_size`.
Byte capacities are converted with the per-rank chunk size from
`kvtrace::Geometry`: `cpu_chunks = floor(cpu_bytes / chunk_bytes_per_rank)`,
and the same for disk. All ranks of an instance hold the same keys (the key
includes the worker id, so each rank has its own copy of each chunk's shard),
so one rank's tier stands for the instance. For MLA with
`save_only_first_rank`, only the first rank stores; its capacity is the one
used.

The filter refuses:

- `gpu_chunks` below the trace's `max_chunks` when the GPU tier is on (vLLM
  cannot run a request whose prompt does not fit its KV cache);
- hybrid geometry (Scope);
- a capacity that is not 0 but holds less than one chunk, because rounding it
  down would turn the tier off;
- an input file with `kvtrace.version = "2"` (its `chunks` are already a
  suffix; see "Output format");
- a request whose `chunks` holds the same id twice. The fixture
  `crates/kvtrace/tests/fixtures/mooncake/trace.jsonl` has no such request.
  The source read here does not settle whether real Mooncake traces have
  any. The error names the request.

### State

Per instance:

- GPU tier: an ordered list of chunk ids, least recent first, at most
  `gpu_chunks` entries.
- CPU tier: an ordered list of chunk ids, least recent first, at most
  `cpu_chunks` entries.
- Disk tier: the same, `disk_chunks` entries.

Global:

- Router state: a round-robin counter, or a trie keyed on chunk ids mapping
  each node to the set of instances that were sent that prefix (production-
  stack's form, never evicted), or nothing for `session` (a hash of
  `session_id`; a null session falls back to round-robin).
- The set of chunk ids ever stored, which stands for the remote (step 4 and
  A5).

With LRU, each tier is a hash map plus an intrusive list: O(1) per chunk.
Memory is O(capacity) per tier plus O(distinct chunks) for the remote set.

### Tier operations

Every step uses these definitions.

- A tier with capacity 0 is skipped: it has no hits, touches do nothing, and
  inserts do nothing.
- Touch: move the entry to the most-recent end.
- Insert: if the chunk is present, leave it where it is (answers 2 and 3).
  Otherwise, while the tier is full, evict the least recent evictable entry;
  if no entry is evictable, do not insert the chunk. Then append the chunk
  at the most-recent end.
- Evictable: every entry, except that during step 5 the CPU entries
  `c[0..Lc)` are not evictable (pinned by the lookup, answer 6). Disk hits
  do not pin CPU copies: each backend pins only the keys its own `contains`
  reports (`local_cpu_backend.py:127-135`). The pins end before step 6,
  because LMCache unpins before the save (`vllm_v1_adapter.py:1137-1139`).

### Steps for one request

Requests are processed in trace order (the reader enforces non-decreasing
timestamps). For request `c[0..n)` with `input_tokens = T`:

1. Route: choose instance `k`. For `prefix`, walk the trie along `c`, take
   the instances on the deepest node reached (all instances if none), pick
   one with the seeded RNG, and insert `c` under it.
2. GPU lookup: `G` = longest prefix of `c` in `k`'s GPU tier, capped at
   `min(n, floor((T - 1) / chunk_tokens))`.
3. Local LMCache lookup: `Lc` = longest prefix of `c` in the CPU tier;
   `Ld` = longest prefix of `c[Lc..n)` in the disk tier; `L = Lc + Ld`.
   Touch the CPU hits `c[0..Lc)` in reverse order, so `c[0]` ends most
   recent. Touch the disk hits `c[Lc..L)` in reverse order.
4. Remote: `r` = longest prefix of `c[L..n)` in the ever-stored set (an
   unbounded remote, A5).
5. Loads: if `L + r <= G`, nothing is loaded (answer 1). Otherwise, for each
   index `j` in `max(Lc, G) .. L + r`, in prefix order: if `j < L` (a disk
   hit), touch `c[j]` in the disk tier; then insert `c[j]` into the CPU tier
   (answer 3).
6. Stores: for each chunk in `c[L+r..n)`, in prefix order: insert it into the
   CPU tier; if the disk tier holds it, touch it there, otherwise insert it;
   add it to the ever-stored set.
7. GPU update: remove `c[0..n)` from the GPU tier where present, evict least
   recent entries until `n` slots are free, then append `c[n-1], ..., c[0]`,
   so `c[0]` is most recent and `c[n-1]` is the first of this request to be
   evicted (answer 4: tail-first free order).
8. Emit the request with `chunks = c[L..n)`, `local_chunks = L`,
   `gpu_skip_chunks = g = max(0, G - L)`, and `instance = k`.

In this model `r >= g` holds: every chunk of an earlier request is in the
ever-stored set by the end of that request, and the GPU tier holds only such
chunks, so `c[L..G)` is in the set. It does not hold for vLLM in general,
because vLLM's GPU cache also holds output blocks (answer 4), which LMCache
does not store by default (answer 2).

### Output format

Version 1 (`crates/kvtrace/src/format.rs`) has `timestamp`, `req_id`,
`input_tokens`, `output_tokens`, `chunks` and `session_id`. The reader looks
columns up by name (`format.rs` `Columns::from_batch`) and does not read other
columns. A reader that knows only version 1 refuses any other
`kvtrace.version`.

A filtered file is written with `kvtrace.version = "2"`. Unfiltered files
stay version `"1"`. An older reader refuses a filtered file instead of
reading a suffix as the full prefix. The current reader accepts both.

Version 2 differs from version 1 in these ways:

- `chunks` holds the chunks after the first `local_chunks` chunks of the
  prompt: element `i` is prompt chunk `local_chunks + i`. An empty list means
  the local tiers served every full chunk.
- `input_tokens` still counts the whole prompt.
- Three non-null `u32` columns: `local_chunks` (`L`), `gpu_skip_chunks`
  (`g`, counted from the start of `chunks`) and `instance` (`k`).
- `kvtrace.max_chunks` keeps its meaning, the longest `chunks` list in the
  file.
- Footer metadata under `kvtrace.tiers.*` records the configuration, the
  geometry, the derived chunk capacities, and `kvtrace.tiers.duration = "zero"`.

`Request` gains the three fields. Reading a version 1 file sets them to 0.
Struct-literal construction of `Request` in downstream crates breaks;
kvtrace is 0.x, so the change takes a minor-version bump.

What each consumer must do:

- `kv expand` then `cachesim simulate`: `kv expand` reads through the
  reader and maps whatever is in `chunks`. Object ids do not
  depend on position, so trimming does not change them.
  `KvObject::chunk_index` from `ObjectMapper::objects(&req.chunks)` is a
  position within the suffix; the prompt position is `local_chunks +
  chunk_index`. `kv expand` does not use it.
  `kv expand` compares its geometry with the one recorded under
  `kvtrace.tiers.*` and refuses a version 2 file when they give different
  objects or sizes, because
  the filter converted byte capacities with the recorded geometry.
  Every row stays a GET with fill on miss, which matches the remote's
  EXISTS-then-PUT sequence on a miss. On a hit inside the first
  `gpu_skip_chunks` chunks, the real engine does not load the object, while
  a GET row counts its bytes as read. `kv expand` rows stay unchanged, and
  the README states that hit bytes for those rows are overstated. Hit and
  miss counts are right if the remote store updates recency the same way for
  an EXISTS and a GET; whether it does depends on the store and is not
  settled here.
- cachecannon's replay depends on `kvtrace` only and does not need
  `cachetrace`. It must update to the kvtrace release that accepts version 2,
  replay `chunks` as the remote-visible part of the prompt, issue no GET for
  the first `gpu_skip_chunks` of them, and add `local_chunks` to any chunk
  position it uses. It must size objects with the geometry recorded under
  `kvtrace.tiers.*`, or refuse the file.
- A request served entirely locally is written with an empty `chunks` list,
  so request counts and timestamps are preserved.

### Where the code lives

`kvtrace`. The filter is request-level, needs `Geometry` for byte capacities,
and needs nothing from `cachetrace`, so it can live in kvtrace without
breaking the rule that kvtrace must not depend on cachetrace. It needs only
`std`, so it builds with `--no-default-features`. Placing it there lets
cachecannon run the filter in-process on a request stream without writing a
file.

- `crates/kvtrace/src/tiers.rs`: tier state, the shared `Remote`, the
  per-request step (`LocalTiers::serve(&Request, &mut Remote) -> Served`) and
  `Cluster` (router, instances and remote), no I/O.
- `crates/kvtrace/src/router.rs`: the routers and their state.
- `crates/kvtrace/src/format.rs`: version 2, the new columns and fields, and
  the `kvtrace.tiers.*` metadata keys.
- `crates/kvtrace/src/filter.rs`: reader-to-writer driver using
  `output::plan_output`.
- `crates/cachesim/src/main.rs`: `cachesim kv tiers` subcommand.
- `crates/cachesim/src/kv.rs`: the geometry check for version 2 files, and a
  test that a version 2 file expands to rows for the suffix.

A new `kvtrace::Error` variant (for example an invalid tier configuration)
needs its arm in the `From` impls in `crates/cachesim/src/lib.rs`.

### Choices

- Output shape: trimmed `chunks` plus `local_chunks`, `gpu_skip_chunks` and
  `instance`, written as version 2.
- Request duration: zero, recorded in the output metadata.
- Remote inside the filter: unbounded, so the output does not depend on one
  remote configuration.
- `kv expand` rows: unchanged, with the byte overstatement documented.
- Capacity units: bytes for CPU and disk, tokens for the GPU.
- Default router: `round-robin`.

### Approximations and the direction of their error

"Remote traffic" means EXISTS, GET and PUT counts at the remote store.

| # | Approximation | Effect | Direction |
|---|---------------|--------|-----------|
| A1 | Zero request duration: no concurrent requests, no blocks held by running requests, no puts in flight | GPU and CPU have more free capacity than in reality; a request can hit chunks a concurrent earlier request has not stored yet | local hits, EXISTS, GET and PUT either way; see below |
| A2 | Output (decode) tokens not added to the GPU tier, though vLLM caches them (answer 4) | GPU capacity effectively larger | GPU hits overstated, remote GETs understated; PUT unaffected; EXISTS unaffected with the CPU tier off, and either way with it on, because loads skip chunks the GPU holds |
| A3 | GPU tier in whole chunks, not 16-token blocks; tokens after the last full chunk not counted | GPU holds slightly more chunks; a chunk with some tail blocks evicted counts as fully present until evicted | remote GETs understated |
| A4 | Byte capacity divided by chunk size, ignoring allocator alignment and the CPU pool's use as a staging buffer | CPU and disk hold more chunks | first-round EXISTS and GET understated; PUT unaffected with an unbounded remote; EXISTS over both rounds either way |
| A5 | Unbounded remote for steps 4 to 6 | when a finite remote has evicted a chunk the engine re-stores it into CPU and disk; the filter does not | first-round EXISTS and GET overstated, PUT understated; EXISTS over both rounds and local hits either way; see below |
| A6 | One request's stores and loads handled as one batch, with chunk-by-chunk eviction | see below | see below |
| A7 | `prefix` router on 256-token chunk ids instead of 128-character text chunks | coarser matching | not known |
| A8 | One tier state per instance for all TP ranks; lookup minimum over ranks not modelled | ranks would diverge only with per-rank failures or MLA first-rank storage | none expected for dense; MLA uses first-rank capacity |
| A9 | Second-round EXISTS (answer 1) left to consumers | the filter output carries what is needed | none if consumers apply it; EXISTS understated if they do not |
| A10 | Mooncake partial-last-block ids (existing, see README) | prefix reuse undercounted in the input | local and remote hits understated equally |

A1 in detail. Two concurrent requests can both PUT a chunk that neither finds
in the remote, which raises PUT. Stores truncated because of puts in flight can
lower it: a truncated tail that no later request asks for is never PUT (A6).
Local hits move both ways: a request pins its CPU hits until its first store,
which can keep a shared prefix in the CPU tier, and a request cannot hit chunks
that a concurrent one has not stored yet.
`experiments/local-tiers/model_ext.py` extends the model with durations; it
does not model puts in flight, and no engine was run. PUT rose in every
Mooncake run with a duration. With the GPU off, one instance, a 5 GiB CPU tier,
10,000 prefill and 50 decode tokens per second, and pins held until the request
ends, which is longer than LMCache holds them, local hits changed by +5.7% on
conversation, +4.4% on toolagent and −9.4% on synthetic. With pins released at
arrival the changes were −2.8%, +0.55% and −12.3%.

A5 in detail. A finite remote holds fewer of a request's chunks, so the first
EXISTS round stops earlier and GETs become PUTs. More local hits can add
second-round EXISTS: over both rounds, EXISTS was higher with the finite remote
in one run of `model_ext.py` (toolagent, four instances, H100, a remote of 50%
of the distinct chunks: 471,719 against 471,706). In the Mooncake runs with the
GPU off, local hits fell by at most 0.22% at a remote of 1% of the distinct
chunks, because stores do not pin the request's CPU hits. With an H100's GPU
tier on they rose, from 22 to 5,191 on conversation with one instance, in the
model where an EXISTS does not refresh recency in the remote; where it does,
they did not change on conversation or toolagent.

A6 in detail. LMCache stores one request's chunks in steps (answer 2),
allocates all buffers of a step before any put, and keeps the first chunks of
a step that does not fit.
The filter stores the whole request in step 6, one chunk at a time, so a
store larger than the CPU tier evicts its own earlier chunks and keeps the
last `cpu_chunks`. Loads differ the same way: LMCache holds every loaded
buffer until the retrieve ends, while step 5 lets a later load evict an
earlier one of the same request. A load that needs more buffers than the
tier can free waits in LMCache without a limit (answer 2). A load that needs
more than the tier can free even when no other request holds buffers cannot
complete. The filter models neither: it streams the load chunk by chunk.
Batching makes no difference when a request's store fits in the CPU
tier, its load fits beside its pinned hits, and no other request holds
buffers. A smaller difference remains: LMCache allocates a buffer even for a
chunk the CPU tier already holds, which can evict an entry, and the filter
does not (A4). How often truncation occurs at default settings depends on
remote write speed, which the filter does not model (A1). When it occurs, for
the affected request and the requests after it:

- PUT: LMCache sends the truncated tail to no backend, so the filter's PUT
  count for that request is higher. A later request with the same prefix
  misses that tail in LMCache's remote and PUTs it then, where the filter
  issues a GET.
- EXISTS: LMCache keeps the head of each step's store in CPU. When the store
  is one step, a later request with the same prefix gets a longer `Lc` and
  asks the remote about fewer keys. The filter keeps the tail, so `c[0]` is
  evicted and `Lc = 0`; the filter overstates EXISTS. When the store takes
  several steps, a later step can evict `c[0]` in LMCache too.
- GET: the filter overstates GETs for chunks LMCache holds locally and
  understates them for the tail LMCache never stored.

T5's summary reports the number of requests whose step-6 store or step-5
load exceeded `cpu_chunks` chunks. A request counts once. The count is 0 when
the CPU tier is off. The count leaves
out truncation caused by writes in flight and by other requests' pins, and
includes stores that LMCache completes in several steps without truncation.

PUTs: with write-through and an unbounded remote, a chunk is PUT exactly
when it is first seen, whatever the local tiers hold. Local tiers change the
PUT count only through a finite remote. After the remote evicts a chunk, the
chunk is PUT again when a request has it in `c[L..n)` and reaches it: a chunk
held locally after the first local miss is re-PUT if the remote lacks it.
Only chunks inside the local prefix hit `c[0..L)` are not re-PUT, because the
remote is not asked about them.

A4 understates first-round EXISTS and GET. A5 overstates both and understates
PUT. A1 moves all three either way. The result is neither an upper nor a lower
bound on remote traffic. `experiments/local-tiers/README.md` reports the
A1 and A5 sensitivities separately.

### Validation

Control (no change): all local tiers at zero capacity
(`gpu_capacity_tokens = 0`, `cpu_bytes = 0`, `disk_bytes = 0`). This is
`enable_prefix_caching = False` and `local_cpu = False` with no disk; the CPU
pool still exists as a staging buffer (answer 4) but caches nothing. The
filter must emit every request with `chunks` equal to the input,
`local_chunks = 0`, `gpu_skip_chunks = 0`, and `instance` from the router;
and `kv expand` of the output must produce the same rows as `kv expand` of
the input. This must hold for every router and every instance count.

Second control: GPU tier on, CPU and disk off. Answer 1 predicts that
`chunks` and `local_chunks` are unchanged from the input and only
`gpu_skip_chunks` moves. A change in `chunks` means the implementation has
the GPU removing EXISTS traffic, which LMCache does not do.

Third control: `instances = 1` with each router gives identical output.

Both worked examples below use one instance, `chunk_tokens = 256`, LRU, and
an unbounded remote. Tier lists are written least recent first. The EXISTS,
GET and PUT columns are what a consumer replaying the output against an
unbounded remote with a per-key connector issues in the first round.

Example 1: GPU 4 chunks, CPU 4 chunks, disk off.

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
  evicts the least recent, 2: [3,4,5,6]. GPU: 1,2 are in use; 3,6 need 2
  slots, so 5,4 are evicted; then 6,3,2,1 are appended: [6,3,2,1].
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

Example 1 does not exercise the disk tier, pinning, or loads from disk.
Example 2 does: GPU 4 chunks, CPU 3 chunks, disk 5 chunks.

| Req | chunks | T | G | Lc | out `chunks` | L | g | EXISTS | GET | PUT | CPU | disk | GPU |
|-----|--------|---|---|----|--------------|---|---|--------|-----|-----|-----|------|-----|
| S1 | 1,2,3,4 | 1024 | 0 | 0 | 1,2,3,4 | 0 | 0 | 1 | 0 | 4 | 2,3,4 | 1,2,3,4 | 4,3,2,1 |
| S2 | 1,2,3,4 | 1024 | 3 | 0 | (empty) | 4 | 0 | 0 | 0 | 0 | 2,3,4 | 3,2,1,4 | 4,3,2,1 |
| S3 | 1,2,3 | 768 | 2 | 0 | (empty) | 3 | 0 | 0 | 0 | 0 | 2,3,4 | 4,2,1,3 | 4,3,2,1 |
| S4 | 1,2 | 522 | 2 | 0 | (empty) | 2 | 0 | 0 | 0 | 0 | 2,3,4 | 4,3,2,1 | 4,3,2,1 |
| S5 | 5,6,7 | 778 | 0 | 0 | 5,6,7 | 0 | 0 | 1 | 0 | 3 | 5,6,7 | 2,1,5,6,7 | 1,7,6,5 |
| S6 | 5,6,7 | 778 | 3 | 3 | (empty) | 3 | 0 | 0 | 0 | 0 | 7,6,5 | 2,1,5,6,7 | 1,7,6,5 |
| S7 | 1 | 256 | 0 | 0 | (empty) | 1 | 0 | 0 | 0 | 0 | 6,5,1 | 2,5,6,7,1 | 7,6,5,1 |
| S8 | 1,2,3,4 | 1034 | 1 | 1 | 3,4 | 2 | 0 | 2 | 2 | 0 | 1,3,4 | 5,6,7,1,2 | 4,3,2,1 |
| S9 | 1,2,3 | 778 | 3 | 1 | 3 | 2 | 1 | 1 | 0 | 0 | 3,4,1 | 5,6,7,1,2 | 4,3,2,1 |

What each row tests:

- S1: write-through to CPU and disk; the CPU's insert evicts its oldest entry
  (1) while the disk keeps all four; GPU tail-first order.
- S2: the disk lookup starts at `c[0]` when `Lc = 0`. The `T - 1` cap: the
  GPU holds all four chunks but `G = floor(1023/256) = 3`, so chunk 4 is
  loaded from disk. The disk lookup touch in reverse order gives [4,3,2,1];
  the load of 4 touches it again: [3,2,1,4]. Inserting 4 into the CPU,
  which holds it, moves nothing.
- S3: `G = floor(767/256) = 2`. Lookup touches 3,2,1 give [4,3,2,1]; the
  load of 3 touches it: [4,2,1,3]. The CPU holds 3 and does not move it.
- S4: `L + r = 2 <= G = 2`, so nothing is loaded and the disk tier gets only the
  lookup touch: [4,3,2,1].
- S5: a new prefix evicts across all three tiers.
- S6: CPU lookup hits touched in reverse order: [7,6,5]. `g = max(0, 3 - 3)
  = 0`, not `G`.
- S7: the GPU holds 1, but `T = 256` caps `G` at 0. The disk hit is loaded
  and written to the CPU (answer 3), evicting 7.
- S8: `Lc = 1` (1), `Ld = 1` (2), `r = 2` (3,4). Loads are 2 (from disk,
  touched there), 3 and 4 (from the remote). Inserting 3 and 4 into a full
  CPU must skip the pinned 1: 2 evicts 6, 3 evicts 5, 4 evicts 2. A second
  EXISTS round over 3,4 applies (`L > 0`, `r > g`).
- S9: `G = 3 > L = 2`, so `g = 1`, and `L + r = 3 <= G`, so nothing is
  loaded: one EXISTS (3, hit), no GET.

Totals with the filter: EXISTS 5 (plus 2 in S8's second round), GET 2, PUT 7,
`kv expand` rows 10. The control: EXISTS 1+4+3+2+1+3+1+4+3 = 22, GET
0+4+3+2+0+3+1+4+3 = 20, PUT 7, `kv expand` rows 27.

These rules are checked by the two examples together and not by example 1
alone: the `T - 1` cap on `G` (S2, S3, S7), pinning (S8, S9), the disk lookup touch and its order (S2 to S6), the
disk touch on load (S2, S3), and disk-to-CPU promotion (S7 to S9).

Both examples should be unit tests of `LocalTiers::serve`, asserting
`(chunks, L, g)` per request and the tier contents after each request.

Real-trace check: on the Mooncake conversation trace with Qwen3-8B at TP 1,
sweep `cpu_bytes` over 0, 1, 5 and 20 GiB with the GPU off. Prediction:
`local_chunks` total rises with capacity and the 0 GiB point equals the
control. If the curve is flat, check that the CPU tier's hit counter
increments before reporting the result.
Result: 0, 12,947, 22,751 and 24,181 chunks, and the control held
(`experiments/local-tiers/results/sweep.csv`, `controls.csv`).

## Implementation tasks

Each is reviewable alone, in this order.

- T1 `kvtrace::tiers`: an LRU chunk tier (insert-if-absent without refresh,
  touch, reverse-order touch, a pin set during a step, eviction that skips
  pinned entries and declines the insert when none is evictable, capacity 0
  as off) and the GPU tier's append-in-reverse update. Unit tests only.
- T2 `kvtrace::tiers`: `LocalTiers` for one instance and the per-request
  steps 2 to 8, with both worked examples, the zero-capacity control and the
  GPU-only control as tests. Refuses hybrid geometry, a GPU smaller than
  `max_chunks`, and a request with a repeated chunk id.
- T3 Routers: round-robin, session (null falls back to round-robin), and
  prefix trie on chunk ids with a seeded RNG; the `instances = 1` control.
- T4 Format: version 2; `local_chunks`, `gpu_skip_chunks`, `instance`
  columns and `Request` fields; `kvtrace.tiers.*` metadata; the reader
  accepts versions 1 and 2 and sets the fields to 0 for version 1; the
  writer writes version 2 only when asked for a filtered file, and returns
  an error for a version 1 file given a request with nonzero tier fields.
  Update the `chunks` and `chunk_index` descriptions in `format.rs`,
  `objects.rs` and the README for version 2. Round-trip
  tests for both versions, and the existing pyarrow-written fixture read as
  version 1.
- T5 Driver and CLI: `filter_to_parquet` in kvtrace using `plan_output`,
  refusing a version 2 input; `cachesim kv tiers` with the configuration
  flags; README section; a summary on stderr (requests, chunks in, chunks
  out, local and GPU-skip counts, and the A6 count of requests whose store
  or load exceeded `cpu_chunks`).
- T6 `kv expand`: refuse a version 2 file whose recorded geometry gives
  other objects or sizes than the one given; a test that a version 2 file expands to rows for the
  suffix only; README text on the GET-byte overstatement for the first
  `gpu_skip_chunks` rows of a request.
- T7 Validation run on the Mooncake traces: control equality, the CPU sweep
  above, and the A1/A5 sensitivity; results recorded with commands.
- Follow-up outside this repository: cachecannon updates kvtrace, reads
  version 2, sizes objects with the geometry recorded under `kvtrace.tiers.*`
  or refuses the file, skips GETs for the first `gpu_skip_chunks` of
  `chunks`, and offsets chunk positions by `local_chunks`.
- Follow-up: read LMCache's multiprocess connector and L1/L2 managers for
  the same seven questions, then lift the hybrid refusal.
