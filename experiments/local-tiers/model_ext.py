"""tiers_model.Model extended with the two approximations this experiment
estimates.

A1, request duration. Request i arrives at its trace timestamp and takes
d_i = input_tokens / prefill_rate + output_tokens / decode_rate seconds
(a rate of None contributes 0). At arrival it is routed and does steps 2 to 5
of the design (GPU lookup, local lookup with touches, remote lookup, loads)
against the state at that time. At t_i + d_i it does steps 6 and 7 (stores
into CPU, disk and remote; GPU update). So its new chunks are visible to later
requests only after d_i, and while it runs:
  - its CPU lookup hits c[0..Lc) stay pinned (evictable by nobody);
  - every chunk of c the GPU holds at arrival stays pinned in the GPU, and
    the chunks it does not hold reserve GPU slots, so in-flight requests take
    GPU capacity away from the cache.
Completions at a time <= an arrival's time are done before that arrival, in
order of completion time, ties in trace order. With d_i = 0 every request
completes before the next arrives and the model is the design's (and
tiers_model's) exactly. Queueing is not modelled: when pins and reservations
leave no evictable entry, the GPU goes over capacity and `gpu_overcommit`
counts it. With hold_pins=False (a diagnostic), the CPU pins end after the
request's loads, at arrival, as they do at zero duration. With
pin_stores=True (a diagnostic for A5), the CPU pins end after the request's
stores instead of before them, so a store cannot evict the request's own CPU
hits; the design (and hold_pins=True) releases them before the stores.

Diagnostic counters, taken at each arrival before the lookup: `first_in_gpu`
and `first_in_cpu` count requests whose first chunk is in the routed
instance's GPU or CPU tier; `load_over_cpu` counts requests that load more
chunks than the CPU tier holds.

A5, finite remote. With remote_chunks set, the remote is an LRU of that many
chunks: the remote lookup reads the prefix without changing recency, each GET
moves its chunk to the most-recent end, and each PUT inserts at the
most-recent end (or moves a held chunk there), evicting the least recent.
With exists_touches=True, each EXISTS hit also moves its chunk to the
most-recent end, in prefix order, before the GETs. With remote_chunks = None
the remote is the unbounded ever-stored set.

Remote counts are kept per request with common.add_request, from the r each
request sees. `dup_put` counts PUTs of a chunk the remote holds at that moment
(A1: two requests in flight storing the same chunk); `re_put` counts PUTs of a
chunk that had been PUT before and evicted (A5).
"""
import heapq
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402
import tiers_model as tm  # noqa: E402


class Remote:
    def __init__(self, cap):
        self.cap = cap
        self.d = {}
        self.ever = set()
        self.dup_put = 0
        self.re_put = 0
        self.evictions = 0

    def prefix(self, chunks):
        n = 0
        for c in chunks:
            if c not in self.d:
                break
            n += 1
        return n

    def get(self, c):
        if self.cap is not None and c in self.d:
            del self.d[c]
            self.d[c] = None

    def put(self, c):
        if c in self.d:
            self.dup_put += 1
            if self.cap is not None:
                del self.d[c]
                self.d[c] = None
            return
        if c in self.ever:
            self.re_put += 1
        self.ever.add(c)
        if self.cap is not None:
            while len(self.d) >= self.cap:
                del self.d[next(iter(self.d))]
                self.evictions += 1
        self.d[c] = None


def _pin(pins, keys):
    for x in keys:
        pins[x] = pins.get(x, 0) + 1


def _unpin(pins, keys):
    for x in keys:
        v = pins[x] - 1
        if v:
            pins[x] = v
        else:
            del pins[x]


class Instance:
    def __init__(self, gpu, cpu, disk):
        self.gpu, self.cpu, self.disk = tm.Tier(gpu), tm.Tier(cpu), tm.Tier(disk)
        self.cpu_pins = {}
        self.gpu_pins = {}
        self.gpu_reserved = 0


class ExtModel:
    def __init__(self, router, n, seed, gpu, cpu, disk,
                 prefill_rate=None, decode_rate=None, remote_chunks=None,
                 chunk_tokens=common.CHUNK_TOKENS, hold_pins=True, exists_touches=False,
                 pin_stores=False):
        self.hold_pins = hold_pins
        self.pin_stores = pin_stores
        self.first_in_gpu = 0
        self.first_in_cpu = 0
        self.load_over_cpu = 0
        self.exists_touches = exists_touches
        self.r = tm.Router(router, n, seed)
        self.ct, self.cpu_cap = chunk_tokens, cpu
        self.inst = [Instance(gpu, cpu, disk) for _ in range(n)]
        self.remote = Remote(remote_chunks)
        self.prefill_rate, self.decode_rate = prefill_rate, decode_rate
        self.per_instance = [0] * n
        self.overflow = 0
        self.gpu_overcommit = 0
        self.overcommit_requests = set()  # seq of requests that overcommitted at least once
        self.max_in_flight = 0
        self.cnt = common.counts_zero()
        self.local_chunks = 0
        self.gpu_skip_chunks = 0
        self.chunks_out = 0
        self.pending = []  # heap of (done_ns, seq, closure args)

    def duration_ns(self, T, out_tokens):
        s = 0.0
        if self.prefill_rate:
            s += T / self.prefill_rate
        if self.decode_rate:
            s += out_tokens / self.decode_rate
        return int(round(s * 1e9))

    def _gpu_evict_until(self, inst, need):
        gpu = inst.gpu
        while gpu.cap - len(gpu.d) - inst.gpu_reserved < need:
            for v in gpu.d:
                if v not in inst.gpu_pins:
                    break
            else:
                self.gpu_overcommit += 1
                return True
            del gpu.d[v]
        return False

    def _complete(self, k, c, Lc, stored, present, need, seq=None):
        inst = self.inst[k]
        if self.hold_pins and not self.pin_stores:
            _unpin(inst.cpu_pins, c[:Lc])
        for x in stored:
            inst.cpu.insert(x, inst.cpu_pins)
            if x in inst.disk.d:
                inst.disk.touch(x)
            else:
                inst.disk.insert(x)
            self.remote.put(x)
        if self.hold_pins and self.pin_stores:
            _unpin(inst.cpu_pins, c[:Lc])
        if inst.gpu.cap:
            inst.gpu_reserved -= need
            _unpin(inst.gpu_pins, present)
            for x in c:
                inst.gpu.d.pop(x, None)
            if self._gpu_evict_until(inst, len(c)):
                self.overcommit_requests.add(seq)
            for x in reversed(c):
                inst.gpu.d[x] = None

    def _drain(self, until_ns):
        while self.pending and (until_ns is None or self.pending[0][0] <= until_ns):
            _, _, args = heapq.heappop(self.pending)
            self._complete(*args)

    def arrive(self, seq, ts, c, T, out_tokens, session):
        self._drain(ts)
        self.max_in_flight = max(self.max_in_flight, len(self.pending))
        n = len(c)
        assert len(set(c)) == n
        k = self.r.route(c, session)
        self.per_instance[k] += 1
        return self._start(seq, ts, k, c, T, out_tokens)

    def _start(self, seq, ts, k, c, T, out_tokens):
        """Steps 2 to 5 for request seq on instance k at time ts, and its
        completion scheduled at ts + duration."""
        n = len(c)
        inst = self.inst[k]
        gpu, cpu, disk = inst.gpu, inst.cpu, inst.disk
        if c:
            self.first_in_gpu += c[0] in gpu.d
            self.first_in_cpu += c[0] in cpu.d
        G = min(gpu.prefix(c), n, max(T - 1, 0) // self.ct)
        present, need = [], 0
        if gpu.cap:
            present = [x for x in c if x in gpu.d]
            _pin(inst.gpu_pins, present)
            need = n - len(present)
            if self._gpu_evict_until(inst, need):
                self.overcommit_requests.add(seq)
            inst.gpu_reserved += need
        Lc = cpu.prefix(c)
        Ld = disk.prefix(c[Lc:])
        L = Lc + Ld
        for x in reversed(c[:Lc]):
            cpu.touch(x)
        for x in reversed(c[Lc:L]):
            disk.touch(x)
        _pin(inst.cpu_pins, c[:Lc])
        r = self.remote.prefix(c[L:])
        if self.exists_touches:
            for x in c[L:L + r]:
                self.remote.get(x)
        g = max(0, G - L)
        loads = 0
        if L + r > G:
            for j in range(max(Lc, G), L + r):
                loads += 1
                if j < L:
                    disk.touch(c[j])
                cpu.insert(c[j], inst.cpu_pins)
        if not self.hold_pins:
            _unpin(inst.cpu_pins, c[:Lc])
        for x in c[L + g:L + r]:
            self.remote.get(x)
        common.add_request(self.cnt, n - L, L, g, r)
        stored = c[L + r:]
        if self.cpu_cap and (loads > self.cpu_cap or len(stored) > self.cpu_cap):
            self.overflow += 1
        if self.cpu_cap and loads > self.cpu_cap:
            self.load_over_cpu += 1
        self.local_chunks += L
        self.gpu_skip_chunks += g
        self.chunks_out += n - L
        done = ts + self.duration_ns(T, out_tokens)
        heapq.heappush(self.pending, (done, seq, (k, c, Lc, stored, present, need, seq)))
        return c[L:], L, g, k

    def run(self, a):
        """a: columns from common.read of a version 1 trace. Returns the
        per-request (chunks, L, g, instance) list."""
        out = []
        for i in range(len(a["req_id"])):
            out.append(self.arrive(i, a["timestamp"][i], a["chunks"][i],
                                   a["input_tokens"][i], a["output_tokens"][i],
                                   a["session_id"][i]))
        self._drain(None)
        return out
