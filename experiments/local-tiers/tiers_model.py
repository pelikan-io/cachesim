#!/usr/bin/env python3
"""Independent model of `cachesim kv tiers`, written from the text of
docs/design/local-tiers.md (Configuration, State, Tier operations, Steps,
Output format), the SplitMix64 paper's constants and production-stack's
hashtrie.py / routing_logic.py. No Rust code was translated.

Run with python3 -I. Needs pyarrow; -I hides the user site directory, so it
is added back here."""
import site
site.addsitedir(site.getusersitepackages())
import pyarrow as pa
import pyarrow.parquet as pq

M = (1 << 64) - 1


def splitmix_out(state):
    z = state & M
    z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & M
    z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & M
    return z ^ (z >> 31)


class Rng:
    def __init__(self, seed):
        self.s = seed & M

    def below(self, n):
        self.s = (self.s + 0x9E3779B97F4A7C15) & M
        return (splitmix_out(self.s) * n) >> 64


class TrieNode:
    __slots__ = ("kids", "who")

    def __init__(self):
        self.kids, self.who = {}, set()


class Router:
    """kind: round-robin | session | prefix"""

    def __init__(self, kind, n, seed):
        self.kind, self.n = kind, n
        self.count = 0
        self.root = TrieNode()
        self.rng = Rng(seed)
        self.multi_owner = 0

    def route(self, chunks, session):
        if self.kind == "round-robin" or (self.kind == "session" and session is None):
            k = self.count % self.n
            self.count += 1
            return k
        if self.kind == "session":
            return (splitmix_out((session + 0x9E3779B97F4A7C15) & M) * self.n) >> 64
        node, cand = self.root, set(range(self.n))
        for c in chunks:
            node = node.kids.get(c)
            if node is None:
                break
            both = node.who & cand
            if not both:
                break
            cand = both
            if len(both) > 1:
                self.multi_owner += 1
        cand = sorted(cand)
        k = cand[0] if len(cand) == 1 else cand[self.rng.below(len(cand))]
        node = self.root
        for c in chunks:
            node = node.kids.setdefault(c, TrieNode())
            node.who.add(k)
        return k


class Tier:
    """dict insertion order = recency order, oldest first."""

    def __init__(self, cap):
        self.cap, self.d = cap, {}

    def prefix(self, chunks):
        n = 0
        for c in chunks:
            if c not in self.d:
                break
            n += 1
        return n

    def touch(self, c):
        if c in self.d:
            del self.d[c]
            self.d[c] = None

    def insert(self, c, pinned=()):
        if self.cap == 0 or c in self.d:
            return
        while len(self.d) >= self.cap:
            for v in self.d:
                if v not in pinned:
                    break
            else:
                return
            del self.d[v]
        self.d[c] = None


class Model:
    def __init__(self, router, n, seed, chunk_tokens, gpu, cpu, disk):
        self.r = Router(router, n, seed)
        self.ct, self.cpu_cap = chunk_tokens, cpu
        self.inst = [(Tier(gpu), Tier(cpu), Tier(disk)) for _ in range(n)]
        self.remote = set()
        self.overflow = 0
        self.per_instance = [0] * n

    def serve(self, c, T, session):
        n = len(c)
        assert len(set(c)) == n
        k = self.r.route(c, session)
        self.per_instance[k] += 1
        gpu, cpu, disk = self.inst[k]
        G = min(gpu.prefix(c), n, max(T - 1, 0) // self.ct)
        Lc = cpu.prefix(c)
        Ld = disk.prefix(c[Lc:])
        L = Lc + Ld
        for x in reversed(c[:Lc]):
            cpu.touch(x)
        for x in reversed(c[Lc:L]):
            disk.touch(x)
        r = 0
        while L + r < n and c[L + r] in self.remote:
            r += 1
        loads = 0
        if L + r > G:
            pins = set(c[:Lc])
            for j in range(max(Lc, G), L + r):
                loads += 1
                if j < L:
                    disk.touch(c[j])
                cpu.insert(c[j], pins)
        for x in c[L + r:]:
            cpu.insert(x)
            if x in disk.d:
                disk.touch(x)
            else:
                disk.insert(x)
            self.remote.add(x)
        if gpu.cap:
            for x in c:
                gpu.d.pop(x, None)
            while gpu.cap - len(gpu.d) < n:
                del gpu.d[next(iter(gpu.d))]
            for x in reversed(c):
                gpu.d[x] = None
        if self.cpu_cap and (loads > self.cpu_cap or n - L - r > self.cpu_cap):
            self.overflow += 1
        return c[L:], L, max(0, G - L), k


def capacity(name, value, chunk):
    """Capacity in chunks, or None when the command must refuse it."""
    return None if 0 < value < chunk else value // chunk


def summary_lines(m, tot, q):
    """Lines the summary on stderr must hold, whole lines without indent."""
    p = m.per_instance
    per = ", ".join(map(str, p)) if len(p) <= 16 else (
        f"{min(p)} to {max(p)}, {p.count(0)} of {len(p)} instances with none")
    return [
        f"requests: {q}, chunks in: {tot['chunks_in']}, chunks out: {tot['out']}",
        f"chunks served by the CPU and disk tiers: {tot['local_chunks']}",
        f"chunks out that the GPU holds and the engine does not load: {tot['gpu_skip_chunks']}",
        f"requests per instance: {per}",
        f"requests that load or store more chunks than the CPU tier holds: "
        + (str(m.overflow) if m.cpu_cap else "not counted, the CPU tier is off"),
    ]


SCHEMA = pa.schema([
    pa.field("timestamp", pa.timestamp("ns", tz="UTC"), nullable=False),
    pa.field("req_id", pa.uint64(), nullable=False),
    pa.field("input_tokens", pa.uint32(), nullable=False),
    pa.field("output_tokens", pa.uint32(), nullable=False),
    pa.field("chunks", pa.list_(pa.field("item", pa.uint64(), nullable=False)), nullable=False),
    pa.field("session_id", pa.uint64()),
])
V1 = ["timestamp", "req_id", "input_tokens", "output_tokens", "chunks", "session_id"]


def write_v1(path, rows, chunk_tokens, max_chunks=None, extra=None):
    """rows: dicts with the V1 columns; timestamps are ints (ns)."""
    meta = {"kvtrace.format": "requests", "kvtrace.version": "1",
            "kvtrace.chunk_tokens": str(chunk_tokens)}
    if max_chunks is not None:
        meta["kvtrace.max_chunks"] = str(max_chunks)
    meta.update(extra or {})
    cols = [pa.array([r[f.name] for r in rows], type=f.type) for f in SCHEMA]
    pq.write_table(pa.Table.from_arrays(cols, schema=SCHEMA.with_metadata(meta)), path)


def read(path):
    f = pq.ParquetFile(path)
    md = {k.decode(): v.decode() for k, v in (f.metadata.metadata or {}).items()}
    t = f.read()
    ts = t.column("timestamp").cast(pa.int64())
    out = {n: (ts if n == "timestamp" else t.column(n)).to_pylist() for n in t.column_names}
    return out, md


def compare(inp, out, chunk_tokens, router, n, seed, gpu, cpu, disk):
    """Compare output file `out` with the model run on `inp`.
    Returns (requests, first differences, model)."""
    a, _ = read(inp)
    b, md = read(out)
    m = Model(router, n, seed, chunk_tokens, gpu, cpu, disk)
    diffs = []
    if len(a["req_id"]) != len(b["req_id"]):
        diffs.append(("row count", len(a["req_id"]), len(b["req_id"])))
    tot = dict(chunks_in=0, local_chunks=0, gpu_skip_chunks=0, out=0)
    for i in range(min(len(a["req_id"]), len(b["req_id"]))):
        want = m.serve(a["chunks"][i], a["input_tokens"][i], a["session_id"][i])
        got = (b["chunks"][i], b["local_chunks"][i], b["gpu_skip_chunks"][i], b["instance"][i])
        if want != got:
            diffs.append((i, want, got))
        for col in ("timestamp", "req_id", "input_tokens", "output_tokens", "session_id"):
            if a[col][i] != b[col][i]:
                diffs.append((i, col, a[col][i], b[col][i]))
        tot["chunks_in"] += len(a["chunks"][i])
        tot["out"] += len(want[0])
        tot["local_chunks"] += want[1]
        tot["gpu_skip_chunks"] += want[2]
    foot = {
        "kvtrace.version": "2",
        "kvtrace.requests": str(len(a["req_id"])),
        "kvtrace.chunks": str(tot["out"]),
        "kvtrace.max_chunks": str(max(map(len, b["chunks"]), default=0)),
        "kvtrace.filter.chunks_in": str(tot["chunks_in"]),
        "kvtrace.filter.local_chunks": str(tot["local_chunks"]),
        "kvtrace.filter.gpu_skip_chunks": str(tot["gpu_skip_chunks"]),
        "kvtrace.filter.cpu_overflow_requests": str(m.overflow),
        "kvtrace.filter.instance_requests": ",".join(map(str, m.per_instance)),
        "kvtrace.tiers.gpu_chunks": str(gpu), "kvtrace.tiers.cpu_chunks": str(cpu),
        "kvtrace.tiers.disk_chunks": str(disk), "kvtrace.tiers.instances": str(n),
        "kvtrace.tiers.router": router, "kvtrace.tiers.router_seed": str(seed),
    }
    for k, v in foot.items():
        if md.get(k) != v:
            diffs.append((k, "want", v, "got", md.get(k)))
    return len(a["req_id"]), diffs, m, tot
