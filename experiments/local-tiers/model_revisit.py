"""Revisit-distance write admission for the CPU tier (CACHESIM-73).

`Revisit` is `tiers_model.Model` with the KV Revisit write-admission rule
(arXiv 2612.36911, `research/cachesim-71-kv-revisit`) placed in front of the
CPU tier's inserts. The rule and the gate are defined in
`revisit-predictions.md`. Lookups, touches, eviction, the GPU tier and the
remote set are `tiers_model`'s: when the rule says "no write", the CPU tier's
`insert` does nothing for that request (steps 5 and 6), and nothing else
changes.

The decision is made after routing and before any lookup, by wrapping the
router: `Model.serve` routes first, so the wrapper knows the instance before
`serve` touches a tier. Completion (A1) is done when `serve` returns.

`policy` is one of POLICIES. `native` writes every request and still keeps
C, the marks, the allowances and the turnover samples, so its samples are the
"native ρ" of the task. With `write=True` throughout, `AdmitTier.insert` is
`Tier.insert`, so `native` equals `tiers_model.Model` (control 6).

`tiers_model.py` is not changed (its SHA-256 is pinned in README.md).
Run the scripts that import this with /usr/bin/python3 -I."""
import collections
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tiers_model as tm  # noqa: E402

NS = 1_000_000_000
SAMPLE_NS = 5 * NS
WINDOW_NS = 60 * NS

# policy -> (rule applies, gate used, first visit writes)
POLICIES = {
    "native": (False, False, False),
    "revisit-gate": (True, True, False),
    "revisit-nogate": (True, False, False),
    "revisit-fvw-gate": (True, True, True),
    "revisit-fvw-nogate": (True, False, True),
}


class AdmitTier(tm.Tier):
    """`tiers_model.Tier` whose inserts can be switched off for a request,
    counting the chunks it actually adds."""

    def __init__(self, cap):
        super().__init__(cap)
        self.write = True
        self.inserts = 0
        self.counted = 0   # inserts already put in the turnover window

    def insert(self, c, pinned=()):
        if not self.write:
            return
        had = c in self.d
        super().insert(c, pinned)
        if not had and c in self.d:
            self.inserts += 1


class Inst:
    """Per-instance admission state."""

    def __init__(self, t0):
        self.C = 0
        self.mark = {}
        self.allow = {}
        self.seen = collections.Counter()   # session -> requests so far
        self.gate_until = None              # rule on for ts < gate_until
        self.next_sample = t0
        self.win = collections.deque()      # (ts, inserts) of served requests
        self.win_sum = 0
        self.rho = []                       # rho at every sample, in order


class _Router:
    def __init__(self, inner, hook):
        self.inner, self.hook = inner, hook

    def route(self, chunks, session):
        k = self.inner.route(chunks, session)
        self.hook(k, chunks, session)
        return k


class Revisit(tm.Model):
    """`mutate` names a deliberate fault for control 5:
    `cutoff-le` (Δ <= D writes), `no-allowance` (D <= Δ < 2D never writes),
    `sample-after` (a sample at a request's timestamp is taken after it),
    `null-rule` (a null session goes through the rule as a first visit)."""

    def __init__(self, policy, router, n, seed, chunk_tokens, gpu, cpu, t0, t_last,
                 mutate=None):
        super().__init__(router, n, seed, chunk_tokens, gpu, cpu, 0)
        assert cpu > 0
        self.policy = policy
        self.rule, self.gated, self.fvw = POLICIES[policy]
        self.mutate = mutate
        self.D = cpu
        self.t0, self.t_last = t0, t_last
        self.inst = [(g, AdmitTier(cpu), d) for g, _, d in self.inst]
        self.st = [Inst(t0) for _ in range(n)]
        self.r = _Router(self.r, self._admit)
        self._ts = None
        self._cur = None
        # Per-request records, in trace order: (write, gate_on, delta).
        self.decisions = []
        self.local_turn2 = 0
        self.local_gate_on = 0
        self.local_gate_off = 0
        self.requests_gate_on = 0

    # ---------------------------------------------------------------- gate

    def _sample(self, s, t):
        lo = max(self.t0, t - WINDOW_NS)
        while s.win and s.win[0][0] < lo:
            s.win_sum -= s.win.popleft()[1]
        # Every entry left has ts >= lo; all have ts < t (see sample_upto).
        rho = s.win_sum / self.D
        s.rho.append(rho)
        if rho >= 1:
            end = t + WINDOW_NS
            s.gate_until = end if s.gate_until is None else max(s.gate_until, end)

    def sample_upto(self, s, ts, inclusive=True):
        """Take every sample at a time <= ts (< ts if not inclusive) and
        <= t_last. A request at ts is served after the samples at ts, so the
        window entries are all from requests with timestamp < the sample."""
        while s.next_sample <= self.t_last and (
                s.next_sample <= ts if inclusive else s.next_sample < ts):
            self._sample(s, s.next_sample)
            s.next_sample += SAMPLE_NS

    def finish(self):
        """Take the remaining samples up to the last request's timestamp."""
        for s in self.st:
            self.sample_upto(s, self.t_last)

    # ----------------------------------------------------------- admission

    def _admit(self, k, chunks, session):
        s = self.st[k]
        ts = self._ts
        self.sample_upto(s, ts, inclusive=self.mutate != "sample-after")
        gate_on = self.rule and (not self.gated or
                                 (s.gate_until is not None and ts < s.gate_until))
        delta = None
        if session is not None and session in s.mark:
            delta = s.C - s.mark[session]
        s.C += len(chunks)
        D = self.D
        if not gate_on or (session is None and self.mutate != "null-rule"):
            write = True
        elif delta is None:
            write = self.fvw
        elif delta < D or (self.mutate == "cutoff-le" and delta == D):
            write = True
        elif delta < 2 * D:
            write = s.allow.get(session, 0) == 1 and self.mutate != "no-allowance"
            s.allow[session] = 0
        else:
            write = False
        self.inst[k][1].write = write
        self._cur = (k, write, gate_on, delta)

    def serve(self, c, T, session, ts):
        self._ts = ts
        out = super().serve(c, T, session)
        k, write, gate_on, delta = self._cur
        assert k == out[3]
        cpu = self.inst[k][1]
        cpu.write = True
        s = self.st[k]
        if self.mutate == "sample-after":
            self.sample_upto(s, ts)
        # Inserts by this request, for the turnover window.
        added = cpu.inserts - cpu.counted
        cpu.counted = cpu.inserts
        if added:
            if s.win and s.win[-1][0] == ts:
                s.win[-1] = (ts, s.win[-1][1] + added)
            else:
                s.win.append((ts, added))
            s.win_sum += added
        L = out[1]
        if session is not None:
            if s.seen[session] == 1:
                self.local_turn2 += L
            s.seen[session] += 1
            # Completion, A1: right after the request.
            s.mark[session] = s.C
            s.allow[session] = 1 if (delta is not None and delta < self.D) else 0
        if gate_on:
            self.requests_gate_on += 1
            self.local_gate_on += L
        else:
            self.local_gate_off += L
        self.decisions.append((write, gate_on, delta))
        return out

    # ------------------------------------------------------------- results

    def cpu_inserts(self):
        return sum(t[1].inserts for t in self.inst)

    def rho_all(self):
        return [x for s in self.st for x in s.rho]
