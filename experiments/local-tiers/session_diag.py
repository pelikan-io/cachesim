"""Post-hoc diagnostics for CACHESIM-78 (added after the results; not in
session-eviction-predictions.md, not judged). Usage:

  /usr/bin/python3 -I session_diag.py DATA_DIR

For the GPU-off arms of session-oracle and session-ewma: evictions by the
bucket of the evicted chunk; of the bucket -1 victims, how many some later
request references, and how many of those the next such request's session
had never referenced before. For belady with the H100: requests
where the GPU prefix is longer than the CPU prefix. Writes
results/session-eviction-diag.csv.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import common  # noqa: E402
import model_session as ms  # noqa: E402
import session_eviction as se  # noqa: E402


class Counting:
    """Mixin: count evictions by the bucket of the victim's key, and for
    bucket -1 victims, how many are referenced again later and how many of
    those by a session that is not yet an owner."""

    def victim(self, pinned):
        v = super().victim(pinned)
        if v is not None:
            b = self.key(v)[0]
            bb = self.by_bucket
            bb[b] = bb.get(b, 0) + 1
            if b == -1:
                i, j = self.last_ref[v]
                n = self.nxt[i][j]
                if n != ms.INF:
                    self.reused += 1
                    s = self.x.tr.sess[n]
                    if s not in self.owners.get(v, ()):
                        self.reused_new_owner += 1
        return v

    def begin(self, i, ts, c, session):
        super().begin(i, ts, c, session)
        for j, x in enumerate(c):
            self.last_ref[x] = (i, j)


def make(base):
    cls = type(base.__name__ + "Counting", (Counting, base), {})

    def init(self, ctx):
        base.__init__(self, ctx)
        self.by_bucket = {}
        self.last_ref = {}
        self.nxt = ctx.next_request(0)
        self.reused = 0
        self.reused_new_owner = 0
    cls.__init__ = init
    return cls


class GpuLonger(ms.Belady):
    def begin(self, i, ts, c, session):
        super().begin(i, ts, c, session)
        m = self.x
        gpu, cpu, _ = m.inst[0]
        G = min(gpu.prefix(c), len(c), max(m.tr.toks[i] - 1, 0) // m.ct)
        if G > cpu.prefix(c):
            self.longer += 1

    longer = 0


def one(args):
    data, t = args
    rows = []
    trace, _ = se.load(data, t)
    for gib in se.CPU_GIB:
        cap = se.gib_chunks(gib)
        for name, base in (("session-ewma", ms.SessionEwma),
                           ("session-oracle", ms.SessionOracle)):
            m, outs = ms.run(trace, make(base), common.CHUNK_TOKENS, 0, cap)
            p = m.pol
            bb = p.by_bucket
            rows.append(dict(
                trace=t, cpu_gib=gib, gpu="off", arm=name,
                local_chunks=sum(o[1] for o in outs), cpu_evictions=m.tier.evictions,
                **{f"evict_b{b}": bb.get(b, 0) for b in (-1, 1, 2, 3, 4, 5, 100)},
                b_minus1_reused_later=p.reused,
                b_minus1_reused_by_non_owner=p.reused_new_owner,
                gpu_longer_requests=""))
            print(rows[-1], file=sys.stderr, flush=True)
        m, outs = ms.run(trace, GpuLonger, common.CHUNK_TOKENS,
                         se.GPUS["h100"] // common.CHUNK_TOKENS, cap)
        rows.append(dict(trace=t, cpu_gib=gib, gpu="h100", arm="belady",
                         local_chunks=sum(o[1] for o in outs),
                         cpu_evictions=m.tier.evictions,
                         **{f"evict_b{b}": "" for b in (-1, 1, 2, 3, 4, 5, 100)},
                         b_minus1_reused_later="", b_minus1_reused_by_non_owner="",
                         gpu_longer_requests=m.pol.longer))
        print(rows[-1], file=sys.stderr, flush=True)
    return rows


def main():
    import multiprocessing as mp
    data = sys.argv[1]
    with mp.get_context("spawn").Pool(3) as pool:
        parts = pool.map(one, [(data, t) for t in se.TRACES])
    rows = [r for p in parts for r in p]
    common.write_csv(os.path.join(se.RESULTS, "session-eviction-diag.csv"), rows, list(rows[0]))


if __name__ == "__main__":
    main()
