"""Quick-demotion CPU-tier eviction for CACHESIM-87
(quick-demotion-predictions.md): S3-FIFO and ARC against LRU.

`Quick` is `tiers_model.Model` with its CPU tier replaced by `LruTier`,
`S3FifoTier` or `ArcTier`. `Model.serve` is not changed: it calls
`touch` on the lookup hits `c[0..Lc)` in reverse prefix order and `insert`
on remote loads (pins `c[0..Lc)`) and new stores. Each tier keeps `d`, the
dict of resident chunks, because `Model.serve` reads it (`prefix`). One
instance, disk off.

`NaiveS3Fifo` and `NaiveArc` are control 4's reference implementations:
Python lists, written from SOSP'23 Algorithm 1 and FAST'03 Figure 4
separately from the dict versions.

`tiers_model.py` is not changed (its SHA-256 is pinned in README.md).
Run the scripts that import this with /usr/bin/python3 -I."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tiers_model as tm  # noqa: E402


# ------------------------------------------------------------ lru


class LruTier(tm.Tier):
    """`tiers_model.Tier` with insert and eviction counts."""

    name = "lru"

    def __init__(self, cap):
        super().__init__(cap)
        self.inserts = 0
        self.evictions = 0

    def insert(self, c, pinned=()):
        before = len(self.d)
        had = c in self.d
        super().insert(c, pinned)
        added = (not had) and c in self.d
        self.inserts += added
        self.evictions += before + added - len(self.d)

    def state(self):
        return (tuple(self.d),)


def _oldest(q, pinned):
    """Oldest key of dict `q` not in `pinned`, or None."""
    for v in q:
        if v not in pinned:
            return v
    return None


# ------------------------------------------------------------ s3fifo


class S3FifoTier(tm.Tier):
    """S3-FIFO (SOSP'23 Algorithm 1). S and M are dicts, oldest first; the
    head (newest end) is the end of the dict. `promote_at` is the freq above
    which a chunk leaving S goes to M: 1 per the paper; 0 is control 4's
    mutation."""

    name = "s3fifo"

    def __init__(self, cap, promote_at=1):
        super().__init__(cap)
        self.S, self.M = {}, {}
        self.freq = {}
        self.ghost = {}
        self.s_target = max(1, cap // 10)
        self.ghost_cap = cap - self.s_target if cap else 0
        self.promote_at = promote_at
        self.inserts = 0
        self.evictions = 0

    def touch(self, c):
        if c in self.d:
            self.freq[c] = min(self.freq[c] + 1, 3)

    def _remove(self, v):
        del self.d[v]
        del self.freq[v]
        self.evictions += 1

    def _evict_s(self, pinned):
        """Evict one chunk from S. False if S ran out of evictable chunks."""
        while True:
            v = _oldest(self.S, pinned)
            if v is None:
                return False
            del self.S[v]
            if self.freq[v] > self.promote_at:
                self.M[v] = None
                self.freq[v] = 0
                continue
            self._remove(v)
            if self.ghost_cap:
                if len(self.ghost) >= self.ghost_cap:
                    del self.ghost[next(iter(self.ghost))]
                self.ghost[v] = None
            return True

    def _evict_m(self, pinned):
        while True:
            v = _oldest(self.M, pinned)
            if v is None:
                return False
            del self.M[v]
            if self.freq[v] > 0:
                self.M[v] = None
                self.freq[v] -= 1
                continue
            self._remove(v)
            return True

    def insert(self, c, pinned=()):
        if self.cap == 0 or c in self.d:
            return
        if (len(self.d) >= self.cap and len(pinned) >= len(self.d)
                and all(x in pinned for x in self.d)):
            return
        while len(self.d) >= self.cap:
            if len(self.S) >= self.s_target:
                self._evict_s(pinned) or self._evict_m(pinned)
            else:
                self._evict_m(pinned) or self._evict_s(pinned)
        if c in self.ghost:
            del self.ghost[c]
            self.M[c] = None
        else:
            self.S[c] = None
        self.d[c] = None
        self.freq[c] = 0
        self.inserts += 1

    def state(self):
        return (tuple(self.S), tuple(self.M), tuple(sorted(self.freq.items())),
                tuple(self.ghost))


class NaiveS3Fifo:
    """Reference S3-FIFO on lists. Index 0 = tail (oldest)."""

    name = "s3fifo-naive"

    def __init__(self, cap):
        self.cap = cap
        self.S, self.M, self.G = [], [], []
        self.f = {}
        self.small = max(1, cap // 10)
        self.gcap = cap - self.small if cap else 0
        self.d = _ResidentView(self)
        self.inserts = self.evictions = 0

    def resident(self):
        return self.S + self.M

    def prefix(self, chunks):
        r = set(self.resident())
        n = 0
        for c in chunks:
            if c not in r:
                break
            n += 1
        return n

    def touch(self, c):
        if c in self.resident():
            self.f[c] = min(self.f[c] + 1, 3)

    def insert(self, c, pinned=()):
        if self.cap == 0 or c in self.resident():
            return
        res = self.resident()
        if len(res) == self.cap and not [x for x in res if x not in pinned]:
            return
        while len(self.S) + len(self.M) == self.cap:
            first = "S" if len(self.S) >= self.small else "M"
            if not self.evict(first, pinned):
                self.evict("M" if first == "S" else "S", pinned)
        if c in self.G:
            self.G.remove(c)
            self.M.append(c)
        else:
            self.S.append(c)
        self.f[c] = 0
        self.inserts += 1

    def evict(self, which, pinned):
        q = self.S if which == "S" else self.M
        while True:
            cand = [x for x in q if x not in pinned]
            if not cand:
                return False
            t = cand[0]
            q.remove(t)
            if which == "S" and self.f[t] > 1:
                self.M.append(t)
                self.f[t] = 0
            elif which == "M" and self.f[t] >= 1:
                self.M.append(t)
                self.f[t] -= 1
            else:
                del self.f[t]
                self.evictions += 1
                if which == "S" and self.gcap > 0:
                    self.G.append(t)
                    if len(self.G) > self.gcap:
                        self.G.pop(0)
                return True

    def state(self):
        return (tuple(self.S), tuple(self.M), tuple(sorted(self.f.items())),
                tuple(self.G))


class _ResidentView:
    """Enough of a dict for `Model.serve`: membership and pop (GPU only)."""

    def __init__(self, tier):
        self.t = tier

    def __contains__(self, c):
        return c in self.t.resident()

    def __iter__(self):
        return iter(self.t.resident())

    def __len__(self):
        return len(self.t.resident())


# ------------------------------------------------------------ arc


class ArcTier(tm.Tier):
    """ARC (FAST'03 Figure 4), c = cap. T1, T2, B1, B2 are dicts, LRU
    first. A pinned chunk is passed over; if the list ARC names has no
    evictable chunk the other T list is used, and the evicted id goes to
    that list's ghost."""

    name = "arc"

    def __init__(self, cap, unit_delta=False):
        super().__init__(cap)
        self.T1, self.T2, self.B1, self.B2 = {}, {}, {}, {}
        self.p = 0.0
        self.unit_delta = unit_delta
        self.inserts = 0
        self.evictions = 0

    def touch(self, c):
        if c in self.T1:
            del self.T1[c]
        elif c in self.T2:
            del self.T2[c]
        else:
            return
        self.T2[c] = None

    def _take(self, lst, pinned, ghost):
        """Remove the LRU evictable chunk of T1 or T2 ('T1'/'T2'), falling
        back to the other; with `ghost`, add it to that list's B."""
        order = (("T1", self.T1, self.B1), ("T2", self.T2, self.B2))
        if lst == "T2":
            order = order[::-1]
        for _, t, b in order:
            v = _oldest(t, pinned)
            if v is not None:
                del t[v]
                del self.d[v]
                self.evictions += 1
                if ghost:
                    b[v] = None
                return
        raise AssertionError("no evictable chunk")

    def _replace(self, in_b2, pinned):
        t1 = len(self.T1)
        if t1 >= 1 and ((in_b2 and t1 == self.p) or t1 > self.p):
            self._take("T1", pinned, True)
        else:
            self._take("T2", pinned, True)

    def insert(self, c, pinned=()):
        C = self.cap
        if C == 0 or c in self.d:
            return
        if (len(self.d) >= C and len(pinned) >= len(self.d)
                and all(x in pinned for x in self.d)):
            return
        b1, b2 = len(self.B1), len(self.B2)
        if c in self.B1:
            d1 = 1 if (self.unit_delta or b1 >= b2) else b2 / b1
            self.p = min(self.p + d1, C)
            self._replace(False, pinned)
            del self.B1[c]
            self.T2[c] = None
        elif c in self.B2:
            d2 = 1 if (self.unit_delta or b2 >= b1) else b1 / b2
            self.p = max(self.p - d2, 0)
            self._replace(True, pinned)
            del self.B2[c]
            self.T2[c] = None
        else:
            l1 = len(self.T1) + b1
            tot = l1 + len(self.T2) + b2
            if l1 == C:
                if len(self.T1) < C:
                    del self.B1[next(iter(self.B1))]
                    self._replace(False, pinned)
                else:
                    self._take("T1", pinned, False)
            elif tot >= C:
                if tot == 2 * C:
                    del self.B2[next(iter(self.B2))]
                self._replace(False, pinned)
            self.T1[c] = None
        self.d[c] = None
        self.inserts += 1
        assert len(self.d) <= C

    def state(self):
        return (tuple(self.T1), tuple(self.T2), tuple(self.B1), tuple(self.B2),
                self.p)


class NaiveArc:
    """Reference ARC on lists, index 0 = LRU end."""

    name = "arc-naive"

    def __init__(self, cap):
        self.c = cap
        self.T1, self.T2, self.B1, self.B2 = [], [], [], []
        self.p = 0.0
        self.d = _ResidentView(self)
        self.inserts = self.evictions = 0

    def resident(self):
        return self.T1 + self.T2

    def prefix(self, chunks):
        n = 0
        for x in chunks:
            if x not in self.T1 and x not in self.T2:
                break
            n += 1
        return n

    def touch(self, x):
        for t in (self.T1, self.T2):
            if x in t:
                t.remove(x)
                self.T2.append(x)
                return

    def _lru_out(self, first, pinned, ghost=True):
        pairs = {"T1": (self.T1, self.B1), "T2": (self.T2, self.B2)}
        other = "T2" if first == "T1" else "T1"
        for name in (first, other):
            t, b = pairs[name]
            ok = [y for y in t if y not in pinned]
            if ok:
                t.remove(ok[0])
                if ghost:
                    b.append(ok[0])
                self.evictions += 1
                return

    def replace(self, x, pinned):
        if len(self.T1) >= 1 and ((x in self.B2 and len(self.T1) == self.p)
                                  or len(self.T1) > self.p):
            self._lru_out("T1", pinned)
        else:
            self._lru_out("T2", pinned)

    def insert(self, x, pinned=()):
        c = self.c
        if c == 0 or x in self.T1 or x in self.T2:
            return
        res = self.resident()
        if len(res) >= c and all(y in pinned for y in res):
            return
        if x in self.B1:
            delta = 1 if len(self.B1) >= len(self.B2) else len(self.B2) / len(self.B1)
            self.p = min(self.p + delta, c)
            self.replace(x, pinned)
            self.B1.remove(x)
            self.T2.append(x)
        elif x in self.B2:
            delta = 1 if len(self.B2) >= len(self.B1) else len(self.B1) / len(self.B2)
            self.p = max(self.p - delta, 0)
            self.replace(x, pinned)
            self.B2.remove(x)
            self.T2.append(x)
        else:
            if len(self.T1) + len(self.B1) == c:
                if len(self.T1) < c:
                    self.B1.pop(0)
                    self.replace(x, pinned)
                else:
                    self._lru_out("T1", pinned, ghost=False)
            elif len(self.T1) + len(self.B1) < c:
                total = len(self.T1) + len(self.T2) + len(self.B1) + len(self.B2)
                if total >= c:
                    if total == 2 * c:
                        self.B2.pop(0)
                    self.replace(x, pinned)
            self.T1.append(x)
        self.inserts += 1

    def state(self):
        return (tuple(self.T1), tuple(self.T2), tuple(self.B1), tuple(self.B2),
                self.p)


TIERS = {"lru": LruTier, "s3fifo": S3FifoTier, "arc": ArcTier}


# ------------------------------------------------------------ model


class Quick(tm.Model):
    """One instance, disk off, CPU tier of class `tier` (a name in TIERS or
    a class). Counts `stranded_seen`."""

    def __init__(self, tier, chunk_tokens, gpu, cpu, **kw):
        super().__init__("round-robin", 1, 0, chunk_tokens, gpu, cpu, 0)
        g, _, d = self.inst[0]
        cls = TIERS[tier] if isinstance(tier, str) else tier
        self.cpu = cls(cpu, **kw)
        self.inst = [(g, self.cpu, d)]
        self.stranded_seen = 0

    def serve(self, c, T, session):
        Lc = self.cpu.prefix(c)
        d = self.cpu.d
        self.stranded_seen += sum(1 for x in c[Lc + 1:] if x in d)
        out = super().serve(c, T, session)
        assert out[1] == Lc
        return out


def run(reqs, toks, tier, chunk_tokens, gpu, cpu, **kw):
    m = Quick(tier, chunk_tokens, gpu, cpu, **kw)
    outs = [m.serve(c, t, None) for c, t in zip(reqs, toks)]
    return m, outs
