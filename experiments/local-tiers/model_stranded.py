"""Stranded CPU-tier chunks and a tail-first recency order (CACHESIM-88).

`Counted` is `tiers_model.Model` with counters added: it does not change what
`serve` does. `TailFirst` is the `tail-first` arm: after `Model.serve` has
done its lookups, inserts and touches, it moves every CPU-resident chunk of
the request to the most-recent end in reverse prefix order, so `c[0]` is
most recent and `c[n-1]` least recent. That reorder happens between requests
only; evictions inside one `serve` keep `tiers_model`'s order. It is a
deviation from LMCache v0.5.5, not a configuration of it.

`tiers_model.py` is not changed (its SHA-256 is pinned in README.md). Both
classes model one instance with the disk tier off, which is all this
experiment runs.

Run the scripts that import this with /usr/bin/python3 -I."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tiers_model as tm  # noqa: E402


class CountingTier(tm.Tier):
    """`tiers_model.Tier` that counts inserts and evictions. With `log`, it
    also records the evicted chunk ids in order (slow; for small traces)."""

    def __init__(self, cap, log=False):
        super().__init__(cap)
        self.inserts = 0
        self.evictions = 0
        self.log = [] if log else None

    def insert(self, c, pinned=()):
        before = len(self.d)
        had = c in self.d
        keys = list(self.d) if self.log is not None else None
        super().insert(c, pinned)
        added = (not had) and c in self.d
        self.inserts += added
        self.evictions += before + added - len(self.d)
        if keys is not None:
            self.log.extend(k for k in keys if k not in self.d)


class Counted(tm.Model):
    """`tiers_model.Model` plus the stranded-chunk counters.

    `start_offset` is where the stranded count starts after `Lc`: 1 is the
    definition (`c[Lc+1..)`); any other value is the mutation of control 4a.
    """

    order = "lmcache"

    def __init__(self, chunk_tokens, gpu, cpu, log=False, start_offset=1,
                 sample_every=500):
        super().__init__("round-robin", 1, 0, chunk_tokens, gpu, cpu, 0)
        g, _, d = self.inst[0]
        self.cpu = CountingTier(cpu, log)
        self.inst = [(g, self.cpu, d)]
        self.start_offset = start_offset
        self.sample_every = sample_every
        self.reqs = []           # every request's chunk list, by index
        self.last = {}           # chunk -> (request index, position)
        self.k = dict(stranded_seen=0, stranded_get=0, stranded_gpu=0,
                      stranded_put=0, requests_with_stranded=0)
        self.samples = []        # stranded share after every sample_every requests

    def stranded_share(self):
        """Share of resident CPU chunks for which some earlier chunk of the
        last request that referenced them is not resident; None if empty."""
        d = self.cpu.d
        if not d:
            return None
        bad = 0
        for x in d:
            i, j = self.last[x]
            c = self.reqs[i]
            if any(y not in d for y in c[:j]):
                bad += 1
        return bad / len(d)

    def serve(self, c, T, session):
        n = len(c)
        gpu, cpu, _ = self.inst[0]
        # State at lookup, before any touch or insert.
        G = min(gpu.prefix(c), n, max(T - 1, 0) // self.ct)
        Lc = cpu.prefix(c)
        r = 0
        while Lc + r < n and c[Lc + r] in self.remote:
            r += 1
        res = [x in cpu.d for x in c]
        s = self.start_offset
        k = self.k
        seen = sum(res[Lc + s:])
        k["stranded_seen"] += seen
        k["requests_with_stranded"] += seen > 0
        k["stranded_get"] += sum(res[max(Lc + s, G):Lc + r])
        k["stranded_gpu"] += sum(res[Lc + s:G])
        k["stranded_put"] += sum(res[max(Lc + s, Lc + r):])
        out = super().serve(c, T, session)
        assert out[1] == Lc
        self.after_serve(c)
        i = len(self.reqs)
        self.reqs.append(c)
        for j, x in enumerate(c):
            self.last[x] = (i, j)
        if self.sample_every and (i + 1) % self.sample_every == 0:
            sh = self.stranded_share()
            if sh is not None:
                self.samples.append(sh)
        return out

    def after_serve(self, c):
        pass


class TailFirst(Counted):
    """The `tail-first` arm. `forward=True` is the mutation of control 4b
    (touch in prefix order, so `c[n-1]` ends most recent)."""

    order = "tail-first"

    def __init__(self, *a, forward=False, **kw):
        super().__init__(*a, **kw)
        self.forward = forward

    def after_serve(self, c):
        for x in (c if self.forward else reversed(c)):
            self.cpu.touch(x)


ORDERS = {"lmcache": Counted, "tail-first": TailFirst}
