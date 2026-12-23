"""Shared helpers for the local-tier experiment scripts: reading traces, the
remote-store counts of docs/design/local-tiers.md ("What it computes"), the
ceiling, and CSV output. Run the scripts that import this with /usr/bin/python3 -I."""
import csv
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import tiers_model as tm  # noqa: E402  (adds the user site for pyarrow)

CHUNK_BYTES = 37_748_736  # Qwen3-8B, TP 1: 147,456 bytes/token x 256 tokens
CHUNK_TOKENS = 256
GIB = 2**30


def read(path):
    """Columns as Python lists, and the footer metadata."""
    return tm.read(path)


def counts_zero():
    return dict(exists=0, exists2=0, get=0, put=0, batched_exists=0)


def add_request(cnt, m, L, g, r):
    """Remote requests for one request whose remote-visible part has m chunks,
    local hit L, GPU skip g and remote prefix hit r, for a per-key connector:
    EXISTS over the first min(r + 1, m) chunks, GET for c[L+g..L+r),
    PUT for c[L+r..n), and the second EXISTS round over c[L+g..L+r) when
    L > 0 and r > g. batched_exists counts requests that ask the remote at
    all (one request each with a batched connector)."""
    if m:
        cnt["exists"] += min(r + 1, m)
        cnt["batched_exists"] += 1
    cnt["get"] += max(0, r - g)
    cnt["put"] += m - r
    if L > 0 and r > g:
        cnt["exists2"] += r - g


def replay(chunks, local, gskip):
    """Replay a version 2 trace's `chunks` against an unbounded remote that
    holds what earlier rows PUT. Returns the counts."""
    held = set()
    cnt = counts_zero()
    for c, L, g in zip(chunks, local, gskip):
        r = 0
        while r < len(c) and c[r] in held:
            r += 1
        add_request(cnt, len(c), L, g, r)
        held.update(c[r:])
    return cnt


def ceiling(chunks):
    """Chunks an unlimited local tier serves: for each request, the longest
    prefix found among the chunks of earlier requests."""
    seen = set()
    total = 0
    for c in chunks:
        p = 0
        while p < len(c) and c[p] in seen:
            p += 1
        total += p
        seen.update(c)
    return total


def with_bytes(cnt):
    out = dict(cnt)
    out["exists_total"] = cnt["exists"] + cnt["exists2"]
    out["get_bytes"] = cnt["get"] * CHUNK_BYTES
    out["put_bytes"] = cnt["put"] * CHUNK_BYTES
    out["get_tib"] = round(out["get_bytes"] / 2**40, 2)
    out["put_tib"] = round(out["put_bytes"] / 2**40, 2)
    return out


def write_csv(path, rows, fields):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow({k: r[k] for k in fields})
