"""model_ext.ExtModel with bounded concurrency: running slots, a FIFO queue
per instance and, as a separate switch, wait-for-space in the GPU.

Switch 1, slots: each instance runs at most `slots` requests (None means no
limit). A request is routed at arrival and joins its instance's FIFO queue.
It starts when it reaches the head of the queue and a slot is free; at that
time it does steps 2 to 5 (model_ext's _start: GPU lookup, local lookup with
touches, remote lookup, loads) against the state then, and it completes at
start + duration (steps 6 and 7, as in model_ext). The duration is
model_ext's: input_tokens / prefill_rate + output_tokens / decode_rate. Each
running request keeps the full rates; the rate is not shared.

Switch 2, wait_for_space: the request at the head of the queue starts only
when the routed instance's GPU can take its missing chunks without going over
capacity, that is when the free slots (capacity less held entries less
reservations) plus the entries no running request pins, other than the
request's own present chunks, are at least the number of its chunks the GPU
does not hold. Until then it blocks the requests behind it. Only a completion
on the same instance changes that instance's GPU, so the head is checked
again after each completion there. With the switch off, a request starts
whenever a slot is free and the GPU overcommits as in model_ext. The CPU tier
never makes a request wait: loads and stores larger than it are streamed and
counted (load_over_cpu, cpu_overflow_requests) as in model_ext.

Event order: at an arrival at time t, completions at times <= t are done
first, in order of (completion time, trace order), and each completion
starts the requests its instance's queue can then start, at the completion
time. Then the arrival is routed, queued, and started if it can be. With
slots=None and wait_for_space=False this is model_ext's order exactly.

Counters added here: `overcommit_requests` (in ExtModel) holds the requests
that overcommitted the GPU at least once; `waits` holds each request's
start minus arrival, in ns; `max_queue` is the largest number of requests
waiting (not running) at one instance, taken after each arrival's start
attempt; `space_blocked` counts requests that were at the head of the queue
with a slot free and did not fit in the GPU at least once.
"""
import collections
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import model_ext  # noqa: E402


class ConcModel(model_ext.ExtModel):
    def __init__(self, router, n, seed, gpu, cpu, disk, slots=None, wait_for_space=False,
                 **kw):
        super().__init__(router, n, seed, gpu, cpu, disk, **kw)
        assert slots is None or slots >= 1
        self.slots = slots
        self.wait_for_space = wait_for_space
        self.running = [0] * n
        self.queue = [collections.deque() for _ in range(n)]
        self.waits = []
        self.max_queue = 0
        self.space_blocked = 0
        self._blocked = set()
        self.tokens_in = [0] * n
        self.tokens_out = [0] * n
        self.results = {}

    def _fits(self, k, c):
        inst = self.inst[k]
        gpu = inst.gpu
        if not gpu.cap:
            return True
        pins = inst.gpu_pins
        present_unpinned = 0
        present = 0
        for x in c:
            if x in gpu.d:
                present += 1
                if x not in pins:
                    present_unpinned += 1
        need = len(c) - present
        free = gpu.cap - len(gpu.d) - inst.gpu_reserved
        evictable = len(gpu.d) - len(pins) - present_unpinned
        return free + evictable >= need

    def _try_start(self, k, t):
        q = self.queue[k]
        while q and (self.slots is None or self.running[k] < self.slots):
            seq, arr, c, T, out = q[0]
            if self.wait_for_space and not self._fits(k, c):
                if seq not in self._blocked:
                    self._blocked.add(seq)
                    self.space_blocked += 1
                return
            q.popleft()
            self.running[k] += 1
            self.waits.append(t - arr)
            self.results[seq] = self._start(seq, t, k, c, T, out)

    def _drain(self, until_ns):
        while self.pending and (until_ns is None or self.pending[0][0] <= until_ns):
            done, _, args = model_ext.heapq.heappop(self.pending)
            self._complete(*args)
            k = args[0]
            self.running[k] -= 1
            self._try_start(k, done)

    def arrive(self, seq, ts, c, T, out_tokens, session):
        self._drain(ts)
        self.max_in_flight = max(self.max_in_flight, len(self.pending))
        assert len(set(c)) == len(c)
        k = self.r.route(c, session)
        self.per_instance[k] += 1
        self.tokens_in[k] += T
        self.tokens_out[k] += out_tokens
        self.queue[k].append((seq, ts, c, T, out_tokens))
        self._try_start(k, ts)
        self.max_queue = max(self.max_queue, len(self.queue[k]))

    def run(self, a):
        """a: columns from common.read of a version 1 trace. Returns the
        per-request (chunks, L, g, instance) list in trace order."""
        q = len(a["req_id"])
        for i in range(q):
            self.arrive(i, a["timestamp"][i], a["chunks"][i], a["input_tokens"][i],
                        a["output_tokens"][i], a["session_id"][i])
        self._drain(None)
        assert not any(self.queue) and not any(self.running), "requests left unserved"
        assert len(self.results) == q
        return [self.results[i] for i in range(q)]
