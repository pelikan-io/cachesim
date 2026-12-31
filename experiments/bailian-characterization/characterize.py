#!/usr/bin/env python3
"""Characterize the public Qwen-Bailian usage traces (CACHESIM-86).

Reads the JSONL files of alibaba-edu/qwen-bailian-usagetraces-anon directly
and writes, per file, the statistics listed in CACHESIM-86 to
<outdir>/results.md and <outdir>/results.csv. Stdlib only.

Run:  python3 -I characterize.py OUTDIR FILE.jsonl [FILE.jsonl ...]

Definitions (all of them follow crates/kvtrace/src/bailian.rs):

- Full blocks of a request: the last of its n hash ids holds
  clamp(input_length - 16 (n - 1), 1, 16) tokens; every other block is full.
  Only full blocks count.
- Block key: block k of a request is keyed on (key of block k - 1, hash id
  k), block 0 pairing with a reserved root, so two requests share a key
  exactly when their hash ids agree from the start of the prompt through
  that block. The key of a 256-token chunk k is the key of its last block
  16 k + 15; chunks need all 16 blocks full.
- Ideal hit: an access to a key that an earlier request accessed (infinite
  cache, no eviction). Hit ratio = hits / accesses. A key cannot repeat in
  one request, because a key fixes its depth in the prompt.
- First visit: a request whose parent_chat_id is -1 or names no earlier line.
  Session: the line index of the first request of the parent chain, a cut
  chain starting a new session at the request that names the missing parent.
- Reuse time: time of a hit minus the time of the key's previous access.
  Lifespan: last access minus first access of a key, 0 if it is never reused.
- Hit ratio from 3600 s: hits / accesses over accesses at t >= 3600 s, the
  cache holding everything accessed earlier.
- Percentiles are nearest-rank: the value at sorted index ceil(p n) - 1.
"""

import csv
import hashlib
import json
import math
import os
import sys
from collections import Counter

BLOCK_TOKENS = 16
CHUNK_BLOCKS = 16  # 256-token chunks
TAIL_S = 600.0
WARM_S = 3600.0  # hit ratio also reported over accesses from the second hour  # next-turn probability also reported without the last 10 min


def pct(sorted_vals, p):
    if not sorted_vals:
        return float("nan")
    i = max(0, math.ceil(p * len(sorted_vals)) - 1)
    return sorted_vals[i]


def share_le(sorted_vals, x):
    """Share of values <= x."""
    if not sorted_vals:
        return float("nan")
    lo, hi = 0, len(sorted_vals)
    while lo < hi:
        mid = (lo + hi) // 2
        if sorted_vals[mid] <= x:
            lo = mid + 1
        else:
            hi = mid
    return lo / len(sorted_vals)


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for b in iter(lambda: f.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def full_blocks(n, input_length):
    if n == 0:
        return 0
    last = min(max(input_length - BLOCK_TOKENS * (n - 1), 1), BLOCK_TOKENS)
    return n - 1 + (1 if last == BLOCK_TOKENS else 0)


class ReuseStats:
    """Infinite-cache replay over one key space (blocks or chunks)."""

    def __init__(self):
        self.accesses = 0
        self.hits = 0
        # Accesses and hits at or after WARM_S (the cache state still
        # includes everything before it).
        self.late_accesses = 0
        self.late_hits = 0
        # Of the hits:
        self.h_reader_fv = 0  # (a) the reader is a first visit
        self.h_writer_fv = 0  # (b) the key's first writer is a first visit
        self.h_all_fv = 0  # (c) every earlier access was by a first visit
        self.h_writer_other = 0  # (d) first writer in another session
        self.h_no_own = 0  # (e) no earlier access from the reader's session
        self.reuse_times = []
        # Per key, indexed by key id.
        self.first_t = []
        self.last_t = []
        self.writer_fv = []
        self.writer_sess = []
        self.all_fv = []
        self.sessions = []  # int, or a set once a second session reads it
        self.reused_flags = []  # set by the caller after the replay

    def access(self, key, t, fv, sess):
        self.accesses += 1
        late = t >= WARM_S
        if late:
            self.late_accesses += 1
        if key == len(self.first_t):
            self.first_t.append(t)
            self.last_t.append(t)
            self.writer_fv.append(fv)
            self.writer_sess.append(sess)
            self.all_fv.append(fv)
            self.sessions.append(sess)
            return
        self.hits += 1
        if late:
            self.late_hits += 1
        self.reuse_times.append(t - self.last_t[key])
        self.last_t[key] = t
        if fv:
            self.h_reader_fv += 1
        if self.writer_fv[key]:
            self.h_writer_fv += 1
        if self.all_fv[key]:
            self.h_all_fv += 1
        if self.writer_sess[key] != sess:
            self.h_writer_other += 1
        s = self.sessions[key]
        if isinstance(s, set):
            if sess not in s:
                self.h_no_own += 1
                s.add(sess)
        elif s != sess:
            self.h_no_own += 1
            self.sessions[key] = {s, sess}
        if not fv:
            self.all_fv[key] = False

    def rows(self, prefix):
        h = self.hits
        rt = sorted(self.reuse_times)
        life_all = []
        life_reused = []
        for f, l, r in zip(self.first_t, self.last_t, self.reused_flags):
            life_all.append(l - f)
            if r:
                life_reused.append(l - f)
        life_all.sort()
        life_reused.sort()

        def sh(x):
            return x / h if h else float("nan")

        out = {
            f"{prefix}_accesses": self.accesses,
            f"{prefix}_distinct": len(self.first_t),
            f"{prefix}_hits": h,
            f"{prefix}_hit_ratio": h / self.accesses if self.accesses else float("nan"),
            f"{prefix}_hit_ratio_from_3600s": (
                self.late_hits / self.late_accesses if self.late_accesses else float("nan")
            ),
            f"{prefix}_hit_a_reader_first_visit": sh(self.h_reader_fv),
            f"{prefix}_hit_b_writer_first_visit": sh(self.h_writer_fv),
            f"{prefix}_hit_c_all_earlier_first_visit": sh(self.h_all_fv),
            f"{prefix}_hit_d_writer_other_session": sh(self.h_writer_other),
            f"{prefix}_hit_e_no_earlier_own_session": sh(self.h_no_own),
            f"{prefix}_reuse_p50_s": pct(rt, 0.5),
            f"{prefix}_reuse_p80_s": pct(rt, 0.8),
            f"{prefix}_reuse_p90_s": pct(rt, 0.9),
            f"{prefix}_reuse_le_10s": share_le(rt, 10.0),
            f"{prefix}_reuse_le_600s": share_le(rt, 600.0),
            f"{prefix}_life_all_p50_s": pct(life_all, 0.5),
            f"{prefix}_life_all_p90_s": pct(life_all, 0.9),
            f"{prefix}_life_all_p99_s": pct(life_all, 0.99),
            f"{prefix}_life_all_max_s": life_all[-1] if life_all else float("nan"),
            f"{prefix}_reused_keys": len(life_reused),
            f"{prefix}_life_reused_p50_s": pct(life_reused, 0.5),
            f"{prefix}_life_reused_p90_s": pct(life_reused, 0.9),
            f"{prefix}_life_reused_p99_s": pct(life_reused, 0.99),
        }
        return out


def _share(flags):
    return sum(flags) / len(flags) if flags else float("nan")


def characterize(path):
    digest = sha256(path)
    recs = []
    with open(path, "rb") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            d = json.loads(line)
            recs.append(
                (
                    int(d["chat_id"]),
                    int(d["parent_chat_id"]),
                    float(d["timestamp"]),
                    int(d["input_length"]),
                    d.get("type"),
                    int(d["turn"]),
                    d["hash_ids"],
                )
            )
    n = len(recs)
    index = {}  # chat_id -> line index
    for i, r in enumerate(recs):
        if r[0] in index:
            raise SystemExit(f"{path}: chat_id {r[0]} repeats")
        index[r[0]] = i

    out_of_order = sum(1 for i in range(1, n) if recs[i][2] < recs[i - 1][2])

    # Sessions, first visits, chain depth.
    session = [0] * n
    first_visit = [False] * n
    depth = [0] * n  # 1 + number of in-file ancestors
    cut = [False] * n  # chain reaches a parent that is not an earlier line
    parent_minus1 = 0
    parent_missing = 0
    parent_later = 0
    named_as_parent = [0] * n
    for i, (_cid, par, _t, _il, _ty, _turn, _h) in enumerate(recs):
        if par == -1:
            parent_minus1 += 1
            first_visit[i] = True
            session[i] = i
            depth[i] = 1
            continue
        j = index.get(par)
        if j is None or j >= i:
            if j is None:
                parent_missing += 1
            else:
                parent_later += 1
            first_visit[i] = True
            session[i] = i
            depth[i] = 1
            cut[i] = True
            continue
        named_as_parent[j] += 1
        session[i] = session[j]
        depth[i] = depth[j] + 1
        cut[i] = cut[j]

    turns = sorted(r[5] for r in recs)
    mism_intact = sum(1 for i in range(n) if not cut[i] and recs[i][5] != depth[i])
    n_cut = sum(cut)
    mism_cut = sum(1 for i in range(n) if cut[i] and recs[i][5] != depth[i])
    # For a cut chain, turn - depth is the number of turns lost before the
    # window; check it is constant along a chain (it should be, if turn is
    # chain depth in the source).
    cut_offset_bad = 0
    offset = {}
    for i in range(n):
        if cut[i]:
            o = recs[i][5] - depth[i]
            s = session[i]
            if s in offset and offset[s] != o:
                cut_offset_bad += 1
            offset.setdefault(s, o)
    turn1_with_parent = sum(1 for r in recs if r[5] == 1 and r[1] != -1)
    turn_gt1_minus1 = sum(1 for r in recs if r[5] > 1 and r[1] == -1)

    types = Counter(r[4] for r in recs)

    # Next-turn probability of first-turn requests (parent == -1).
    t_end = recs[-1][2] if n else 0.0
    ft = [i for i in range(n) if recs[i][1] == -1]
    ft_cont = sum(1 for i in ft if named_as_parent[i] > 0)
    ft_early = [i for i in ft if recs[i][2] <= t_end - TAIL_S]
    ft_early_cont = sum(1 for i in ft_early if named_as_parent[i] > 0)
    multi_children = sum(1 for c in named_as_parent if c > 1)

    # Infinite-cache replay.
    blocks = ReuseStats()
    chunks = ReuseStats()
    block_key = {}
    chunk_key = {}
    block_hits_per_key = []
    chunk_hits_per_key = []
    agree = Counter()
    for i, (_cid, _par, t, il, _ty, _turn, h) in enumerate(recs):
        nh = len(h)
        if nh:
            if il > BLOCK_TOKENS * nh:
                agree["beyond"] += 1
            elif il < BLOCK_TOKENS * (nh - 1) + 1:
                agree["short"] += 1
            else:
                agree["agrees"] += 1
        fb = full_blocks(nh, il)
        prev = -1
        fv = first_visit[i]
        s = session[i]
        for k in range(fb):
            kk = (prev, h[k])
            key = block_key.get(kk)
            if key is None:
                key = len(block_key)
                block_key[kk] = key
                block_hits_per_key.append(0)
            else:
                block_hits_per_key[key] += 1
            blocks.access(key, t, fv, s)
            if k % CHUNK_BLOCKS == CHUNK_BLOCKS - 1:
                ck = chunk_key.get(key)
                if ck is None:
                    ck = len(chunk_key)
                    chunk_key[key] = ck
                    chunk_hits_per_key.append(0)
                else:
                    chunk_hits_per_key[ck] += 1
                chunks.access(ck, t, fv, s)
            prev = key
    blocks.reused_flags = [c > 0 for c in block_hits_per_key]
    chunks.reused_flags = [c > 0 for c in chunk_hits_per_key]

    span = recs[-1][2] - recs[0][2] if n else 0.0
    row = {
        "file": os.path.basename(path),
        "sha256": digest,
        "bytes": os.path.getsize(path),
        "requests": n,
        "first_ts_s": recs[0][2] if n else float("nan"),
        "last_ts_s": recs[-1][2] if n else float("nan"),
        "mean_qps": n / span if span > 0 else float("nan"),
        "timestamps_out_of_order": out_of_order,
        "input_vs_hash_ids_agrees": agree["agrees"],
        "input_vs_hash_ids_beyond": agree["beyond"],
        "input_vs_hash_ids_short": agree["short"],
        "parent_minus1": parent_minus1,
        "parent_minus1_share": parent_minus1 / n if n else float("nan"),
        "parent_not_earlier_line_missing": parent_missing,
        "parent_not_earlier_line_later": parent_later,
        "first_visits": sum(first_visit),
        "first_visit_share": sum(first_visit) / n if n else float("nan"),
        "sessions": len(set(session)),
        "first_visit_share_first_600s": _share(
            [first_visit[i] for i in range(n) if recs[i][2] < TAIL_S]
        ),
        "first_visit_share_from_600s": _share(
            [first_visit[i] for i in range(n) if recs[i][2] >= TAIL_S]
        ),
        "turn_p50": pct(turns, 0.5),
        "turn_p90": pct(turns, 0.9),
        "turn_max": turns[-1] if turns else 0,
        "turn_ne_depth_intact_chain": mism_intact,
        "requests_in_cut_chain": n_cut,
        "turn_ne_depth_cut_chain": mism_cut,
        "cut_chain_offset_inconsistent": cut_offset_bad,
        "turn1_with_parent": turn1_with_parent,
        "turn_gt1_parent_minus1": turn_gt1_minus1,
        "types": ";".join(f"{k}={v}" for k, v in sorted(types.items(), key=lambda kv: -kv[1])),
        "first_turn_requests": len(ft),
        "first_turn_next_turn_prob": ft_cont / len(ft) if ft else float("nan"),
        "first_turn_next_turn_prob_excl_last_600s": (
            ft_early_cont / len(ft_early) if ft_early else float("nan")
        ),
        "parents_with_more_than_one_child": multi_children,
    }
    # Per type: share of requests with a parent (multi-turn), and the
    # next-turn probability of the type's first-turn requests.
    for ty, cnt in sorted(types.items(), key=lambda kv: -kv[1]):
        with_parent = sum(1 for r in recs if r[4] == ty and r[1] != -1)
        ft_ty = [i for i in ft if recs[i][4] == ty]
        cont = sum(1 for i in ft_ty if named_as_parent[i] > 0)
        row[f"type_{ty}_multi_turn_share"] = with_parent / cnt
        row[f"type_{ty}_first_turn_next_turn_prob"] = (
            cont / len(ft_ty) if ft_ty else float("nan")
        )
    row.update(blocks.rows("blk16"))
    row.update(chunks.rows("chk256"))
    return row


def fmt(v):
    if isinstance(v, float):
        if math.isnan(v):
            return "n/a"
        if v != 0 and abs(v) < 1:
            return f"{v:.4f}"
        return f"{v:.3f}" if v != int(v) else f"{int(v)}"
    return str(v)


def main(argv):
    if len(argv) < 3:
        raise SystemExit(__doc__)
    outdir = argv[1]
    rows = []
    for p in argv[2:]:
        print(f"reading {p}", file=sys.stderr, flush=True)
        rows.append(characterize(p))
    keys = []
    for r in rows:
        keys += [k for k in r if k not in keys]
    os.makedirs(outdir, exist_ok=True)
    with open(os.path.join(outdir, "results.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["metric"] + [r["file"] for r in rows])
        for k in keys[1:]:
            w.writerow([k] + [r.get(k, "") for r in rows])
    with open(os.path.join(outdir, "results.md"), "w") as f:
        f.write("| metric | " + " | ".join(r["file"] for r in rows) + " |\n")
        f.write("|---" * (len(rows) + 1) + "|\n")
        for k in keys[1:]:
            f.write(f"| {k} | " + " | ".join(fmt(r.get(k, float("nan"))) for r in rows) + " |\n")
    print(open(os.path.join(outdir, "results.md")).read())


if __name__ == "__main__":
    main(sys.argv)
