"""CPU-tier eviction policies for CACHESIM-78 (session-eviction-predictions.md).

`Session` is `tiers_model.Model` with its CPU tier replaced by a
`PolicyTier`, whose victim choice is the policy's. `serve(c, T, session,
ts, idx)` takes the request's timestamp (ns) and its index in the trace,
sets the policy state, then calls `Model.serve` unchanged. GPU tier, store
rule, pins and remote are `tiers_model`'s; one instance; disk off.

Policies: lru, belady, session-ewma, session-oracle, wa. `min_bound()` is
the offline bound, computed on the serialized replay, not a policy.

`tiers_model.py` is not changed (its SHA-256 is pinned in README.md).
Run the scripts that import this with /usr/bin/python3 -I."""
import heapq
import math
import os
import sys
from collections import deque

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tiers_model as tm  # noqa: E402

INF = float("inf")
NS = 1_000_000_000


# ------------------------------------------------------------ tier


class PolicyTier(tm.Tier):
    """`tiers_model.Tier` with the victim chosen by `policy.victim`.
    Dict order is recency, oldest first, exactly as in `Tier`; `seq` is a
    counter that follows it, for use in sort keys. Counts inserts and
    evictions."""

    def __init__(self, cap, policy):
        super().__init__(cap)
        self.p = policy
        self.seq = {}
        self.clock = 0
        self.inserts = 0
        self.evictions = 0

    def _stamp(self, c):
        self.clock += 1
        self.seq[c] = self.clock

    def touch(self, c):
        if c in self.d:
            del self.d[c]
            self.d[c] = None
            self._stamp(c)
            self.p.on_touch(c)

    def insert(self, c, pinned=()):
        if self.cap == 0 or c in self.d:
            return
        while len(self.d) >= self.cap:
            v = self.p.victim(pinned)
            if v is None:
                return
            del self.d[v]
            del self.seq[v]
            self.evictions += 1
            self.p.on_evict(v)
        self.d[c] = None
        self._stamp(c)
        self.inserts += 1
        self.p.on_insert(c)


# ------------------------------------------------------------ policies


class Lru:
    name = "lru"

    def __init__(self, ctx):
        self.x = ctx

    def begin(self, i, ts, c, session):
        pass

    def on_touch(self, c):
        pass

    def on_insert(self, c):
        pass

    def on_evict(self, c):
        pass

    def victim(self, pinned):
        for v in self.x.tier.d:
            if v not in pinned:
                return v
        return None


class Belady(Lru):
    """Evict the evictable chunk whose next containing request is furthest;
    ties: larger position in its prefix, then larger chunk id. `shift` is
    the control-5 mutation (search for the next request from i + 1 + shift).
    Lazy-deletion heap keyed on (-next, -pos, -id)."""

    name = "belady"

    def __init__(self, ctx, shift=0):
        super().__init__(ctx)
        self.nxt = ctx.next_request(shift)
        self.next = {}
        self.pos = {}
        self.heap = []

    def begin(self, i, ts, c, session):
        row = self.nxt[i]
        d = self.x.tier.d
        for j, x in enumerate(c):
            self.next[x] = row[j]
            self.pos[x] = j
            if x in d:
                heapq.heappush(self.heap, (-row[j], -j, -x))

    def on_insert(self, c):
        heapq.heappush(self.heap, (-self.next[c], -self.pos[c], -c))

    def victim(self, pinned):
        d, h, aside, out = self.x.tier.d, self.heap, [], None
        while h:
            k = h[0]
            x = -k[2]
            if x not in d or self.next[x] != -k[0]:
                heapq.heappop(h)
                continue
            if x in pinned:
                aside.append(heapq.heappop(h))
                continue
            out = x
            heapq.heappop(h)
            break
        for k in aside:
            heapq.heappush(h, k)
        return out


class NaiveBelady(Lru):
    """Control 5: rescans the trace forward from i + 1 at every eviction."""

    name = "belady-naive"

    def __init__(self, ctx):
        super().__init__(ctx)
        self.pos = {}

    def begin(self, i, ts, c, session):
        self.i = i
        for j, x in enumerate(c):
            self.pos[x] = j

    def victim(self, pinned):
        reqs = self.x.reqs
        best, bk = None, None
        for x in self.x.tier.d:
            if x in pinned:
                continue
            n = INF
            for j in range(self.i + 1, len(reqs)):
                if x in reqs[j]:
                    n = j
                    break
            k = (n, self.pos[x], x)
            if bk is None or k > bk:
                best, bk = x, k
        return best


def bucket_key(eta, n_active, seq):
    """Sort key, lowest evicted first. eta None = unknown."""
    if n_active == 0:
        return (-1, 0, seq)
    if n_active >= 2:
        return (100, 0, seq)
    if eta is None:
        return (1, 0, seq)
    b = 2 if eta >= 12 else 3 if eta >= 4 else 4 if eta >= 1.2 else 5
    return (b, -math.floor(10 * eta + 0.5), seq)


class SessionBase(Lru):
    """Owners and buckets shared by session-ewma and session-oracle. Keys
    are fixed within one request (one `now`), so they are computed for
    every resident chunk at the request's first eviction and kept in a heap
    for the rest of it; chunks inserted later in the request get keys as
    they are inserted."""

    def __init__(self, ctx):
        super().__init__(ctx)
        self.owners = {}      # chunk -> dict of sessions, most recent last
        self.heap = None
        self.now = 0

    def begin(self, i, ts, c, session):
        self.now = ts
        self.i = i
        self.heap = None
        if session is not None:
            self.arrive(session, ts, i)
            for x in c:
                o = self.owners.get(x)
                if o is None:
                    self.owners[x] = {session: None}
                else:
                    o.pop(session, None)
                    o[session] = None

    def key(self, x):
        o = self.owners.get(x)
        n, eta = 0, None
        if o:
            for s in reversed(o):
                act, e = self.status(s)
                if act:
                    n += 1
                    eta = e
                    if n >= 2:
                        break
        return bucket_key(eta, n, self.x.tier.seq[x])

    def on_insert(self, c):
        if self.heap is not None:
            heapq.heappush(self.heap, (self.key(c), c))

    def on_touch(self, c):
        if self.heap is not None:
            self.heap = None  # recency changed; rebuild (not reached: touches precede inserts)

    def victim(self, pinned):
        d = self.x.tier.d
        if self.heap is None:
            self.heap = [(self.key(x), x) for x in d]
            heapq.heapify(self.heap)
        h, aside, out = self.heap, [], None
        while h:
            x = h[0][1]
            if x not in d:
                heapq.heappop(h)
                continue
            if x in pinned:
                aside.append(heapq.heappop(h))
                continue
            out = heapq.heappop(h)[1]
            break
        for k in aside:
            heapq.heappush(h, k)
        return out


class SessionEwma(SessionBase):
    name = "session-ewma"

    def __init__(self, ctx):
        super().__init__(ctx)
        self.last = {}
        self.ewma = {}
        self.g = None

    def arrive(self, s, ts, i):
        if s in self.last:
            gap = (ts - self.last[s]) / NS
            e = self.ewma.get(s)
            self.ewma[s] = gap if e is None else 0.3 * gap + 0.7 * e
            self.g = gap if self.g is None else 0.3 * gap + 0.7 * self.g
        self.last[s] = ts

    def status(self, s):
        est = self.ewma.get(s, self.g)
        if est is None:
            return True, None
        el = (self.now - self.last[s]) / NS
        if el <= 2 * est:
            return True, max(0.05, est - el)
        return False, None


class SessionOracle(SessionBase):
    name = "session-oracle"

    def __init__(self, ctx):
        super().__init__(ctx)
        self.nxt_ts = {}  # session -> timestamp of its next request, or None
        self.after = ctx.next_in_session()

    def arrive(self, s, ts, i):
        j = self.after[i]
        self.nxt_ts[s] = None if j is None else self.x.ts[j]

    def status(self, s):
        t = self.nxt_ts[s]
        if t is None:
            return False, None
        return True, max(0.05, (t - self.now) / NS)


class Wa(Lru):
    """vLLM PR #22236 (2409b954) variant, fitted online over a trailing
    3,600 s window. Categories come from ctx.category[i]."""

    name = "wa"
    WINDOW = 3600 * NS
    MIN_REUSE = 3 * NS // 10
    HORIZON = 5.0

    def __init__(self, ctx):
        super().__init__(ctx)
        self.cat_of = {}      # resident chunk -> category
        self.lru = {}         # category -> dict of resident chunks, oldest first
        self.last_access = {}  # resident chunk -> ns
        self.prev = {}        # profiler: chunk -> (ns, category)
        self.acc = {}         # category -> deque of access ns
        self.reu = {}         # category -> deque of (ns, reuse ns)
        self.rsum = {}        # category -> sum of reuse ns in window
        self.rmin = {}        # category -> monotonic deque of (ns, reuse ns)
        self.cur = set()
        self.now = 0

    def begin(self, i, ts, c, session):
        self.now = ts
        self.cat = self.x.category[i]
        self.cur = set()
        self.fits = {}
        cat = self.cat
        acc = self.acc.setdefault(cat, deque())
        for x in c:
            acc.append(ts)
            pv = self.prev.get(x)
            if pv is not None:
                rt = ts - pv[0]
                if rt > self.MIN_REUSE:
                    pc = pv[1]
                    self.reu.setdefault(pc, deque()).append((ts, rt))
                    self.rsum[pc] = self.rsum.get(pc, 0) + rt
                    m = self.rmin.setdefault(pc, deque())
                    while m and m[-1][1] >= rt:
                        m.pop()
                    m.append((ts, rt))
            self.prev[x] = (ts, cat)

    def on_touch(self, c):
        k = self.cat_of[c]
        dd = self.lru[k]
        del dd[c]
        dd[c] = None
        self.last_access[c] = self.now

    def on_insert(self, c):
        self.cat_of[c] = self.cat
        self.lru.setdefault(self.cat, {})[c] = None
        self.last_access[c] = self.now
        self.cur.add(c)

    def on_evict(self, c):
        k = self.cat_of.pop(c)
        del self.lru[k][c]
        del self.last_access[c]

    def fit(self, k):
        lo = self.now - self.WINDOW
        acc = self.acc.get(k)
        while acc and acc[0] < lo:
            acc.popleft()
        r = self.reu.get(k)
        if not r:
            return None
        while r and r[0][0] < lo:
            self.rsum[k] -= r.popleft()[1]
        m = self.rmin[k]
        while m and m[0][0] < lo:
            m.popleft()
        if not r or not acc:
            return None
        p = len(r) / len(acc)
        mean = self.rsum[k] / len(r)
        mn = m[0][1]
        a = 1.0 / ((mean - mn) / NS) if mean > mn else 1.0 / (mean / NS)
        return p, a

    def priority(self, k, x):
        if k in self.fits:
            f = self.fits[k]
        else:
            f = self.fits[k] = self.fit(k)
        if f is None:
            return 0.0
        p, a = f
        t = (self.now - self.last_access[x]) / NS
        return p * (math.exp(-a * t) - math.exp(-a * (t + self.HORIZON)))

    def victim(self, pinned):
        seq = self.x.tier.seq
        for skip_cur in (True, False):
            best, bk = None, None
            for k, dd in self.lru.items():
                for x in dd:
                    if x in pinned or (skip_cur and x in self.cur):
                        continue
                    key = (self.priority(k, x), seq[x])
                    if bk is None or key < bk:
                        best, bk = x, key
                    break
            if best is not None:
                return best
        return None


POLICIES = {"lru": Lru, "belady": Belady, "session-ewma": SessionEwma,
            "session-oracle": SessionOracle, "wa": Wa}


# ------------------------------------------------------------ model


class Trace:
    """Columns the policies need: chunks, input tokens, sessions,
    timestamps (ns), categories (or None)."""

    def __init__(self, chunks, toks, sess, ts, category=None):
        self.reqs = chunks
        self.toks = toks
        self.sess = sess
        self.ts = ts
        self.category = category
        self._next = {}
        self._after = None

    def next_request(self, shift=0):
        """nxt[i][j]: smallest request index > i + shift containing
        reqs[i][j], or INF."""
        if shift in self._next:
            return self._next[shift]
        n = len(self.reqs)
        if shift == 0:
            out = [None] * n
            seen = {}
            for i in range(n - 1, -1, -1):
                c = self.reqs[i]
                out[i] = [seen.get(x, INF) for x in c]
                for x in c:
                    seen[x] = i
        else:
            occ = {}
            for i, c in enumerate(self.reqs):
                for x in c:
                    occ.setdefault(x, []).append(i)
            import bisect
            out = []
            for i, c in enumerate(self.reqs):
                row = []
                for x in c:
                    o = occ[x]
                    k = bisect.bisect_right(o, i + shift)
                    row.append(o[k] if k < len(o) else INF)
                out.append(row)
        self._next[shift] = out
        return out

    def next_in_session(self):
        """after[i]: index of the next request of request i's session."""
        if self._after is None:
            n = len(self.reqs)
            out, last = [None] * n, {}
            for i in range(n - 1, -1, -1):
                s = self.sess[i]
                if s is not None:
                    out[i] = last.get(s)
                    last[s] = i
            self._after = out
        return self._after


class Session(tm.Model):
    def __init__(self, trace, policy, chunk_tokens, gpu, cpu, **kw):
        super().__init__("round-robin", 1, 0, chunk_tokens, gpu, cpu, 0)
        self.tr = trace
        self.reqs = trace.reqs
        self.ts = trace.ts
        self.category = trace.category
        cls = policy if isinstance(policy, type) else POLICIES[policy]
        g, _, d = self.inst[0]
        self.tier = PolicyTier(cpu, None)
        self.pol = cls(self, **kw)
        self.tier.p = self.pol
        self.inst = [(g, self.tier, d)]

    def next_request(self, shift=0):
        return self.tr.next_request(shift)

    def next_in_session(self):
        return self.tr.next_in_session()

    def serve(self, c, T, session, ts, idx):
        self.pol.begin(idx, ts, c, session)
        return super().serve(c, T, session)


def run(trace, policy, chunk_tokens, gpu, cpu, **kw):
    """Serve every request. Returns (model, per-request outputs)."""
    m = Session(trace, policy, chunk_tokens, gpu, cpu, **kw)
    outs = []
    for i, c in enumerate(trace.reqs):
        outs.append(m.serve(c, trace.toks[i], trace.sess[i], trace.ts[i], i))
    return m, outs


# ------------------------------------------------------------ bound


def min_bound(reqs, cap, shift=0):
    """Resident references on the serialized replay with Belady replacement
    and bypass, in a cache of `cap` chunks. `shift` is the control-5
    mutation (next use searched from p + 1 + shift)."""
    seq = [x for c in reqs for x in c]
    n = len(seq)
    if shift == 0:
        nxt = [INF] * n
        seen = {}
        for p in range(n - 1, -1, -1):
            nxt[p] = seen.get(seq[p], INF)
            seen[seq[p]] = p
    else:
        import bisect
        occ = {}
        for p, x in enumerate(seq):
            occ.setdefault(x, []).append(p)
        nxt = []
        for p, x in enumerate(seq):
            o = occ[x]
            k = bisect.bisect_right(o, p + shift)
            nxt.append(o[k] if k < len(o) else INF)
    if cap == 0:
        return 0
    res = {}            # chunk -> its next use
    heap = []           # (-next use, chunk), lazy
    hits = 0
    for p, x in enumerate(seq):
        nu = nxt[p]
        if x in res:
            hits += 1
            res[x] = nu
            heapq.heappush(heap, (-nu, x))
            continue
        if len(res) < cap:
            res[x] = nu
            heapq.heappush(heap, (-nu, x))
            continue
        while True:
            k, v = heap[0]
            if v in res and res[v] == -k:
                break
            heapq.heappop(heap)
        if nu >= -heap[0][0]:
            continue    # bypass
        heapq.heappop(heap)
        del res[v]
        res[x] = nu
        heapq.heappush(heap, (-nu, x))
    return hits


def naive_victim(self, pinned):
    """Control 5 cross-check for the session policies: the key of every
    evictable chunk recomputed at every eviction, no heap."""
    best, bk = None, None
    for x in self.x.tier.d:
        if x in pinned:
            continue
        k = self.key(x)
        if bk is None or k < bk:
            best, bk = x, k
    return best


class NaiveSessionEwma(SessionEwma):
    name = "session-ewma-naive"
    victim = naive_victim


class NaiveSessionOracle(SessionOracle):
    name = "session-oracle-naive"
    victim = naive_victim
