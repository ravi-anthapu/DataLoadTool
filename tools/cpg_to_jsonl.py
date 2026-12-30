#!/usr/bin/env python3
"""Convert the customer/product-group CSV dataset to dlt JSONL.

Model 1 from the brief:

    (Customer)-[:HAS_SUMMARY]->(Summary)-[:FOR_PRODUCT_GROUP]->(ProductGroup)

with one Summary node per (customer, productGroup) pair.

Two output modes, and the choice matters at scale:

  --mode expanded   Summary nodes and both relationship types as separate
                    files. The general path: every Summary gets an entry in
                    the key->id map. At 1e9 summaries that map does not fit in
                    memory.

  --mode bridge     Summary rows only, carrying both endpoint keys. The loader
                    creates the node *and* both relationships in one statement,
                    so a Summary id is never needed outside its own transaction
                    and the id map holds only Customers and ProductGroups
                    (~1.01M entries instead of ~1.001B).

Streams throughout; memory is independent of input size.
"""

from __future__ import annotations

import argparse
import csv
import os
import sys


def shard_writer(outdir: str, stem: str, rows_per_shard: int):
    """Yield a write(line) callable that rolls over into numbered shards.

    Sharding is what gives the loader file-level parallelism, and keeps any
    single file small enough to inspect by hand.
    """
    os.makedirs(outdir, exist_ok=True)
    state = {"n": 0, "idx": 0, "fh": None}

    def _open():
        path = os.path.join(outdir, f"{stem}-{state['idx']:05d}.jsonl")
        state["fh"] = open(path, "w", buffering=1 << 20)

    def write(line: str):
        if state["fh"] is None or state["n"] >= rows_per_shard:
            if state["fh"] is not None:
                state["fh"].close()
                state["idx"] += 1
            state["n"] = 0
            _open()
        state["fh"].write(line)
        state["n"] += 1

    def close():
        if state["fh"] is not None:
            state["fh"].close()

    return write, close


def esc(s: str) -> str:
    """Minimal JSON string escaping — faster than json.dumps per field and
    sufficient for these columns."""
    if '"' in s or "\\" in s:
        s = s.replace("\\", "\\\\").replace('"', '\\"')
    return s


def convert_customers(src: str, outdir: str, shard: int) -> int:
    write, close = shard_writer(outdir, "customers", shard)
    n = 0
    with open(src, newline="") as fh:
        r = csv.reader(fh)
        next(r)  # header: customerId,name,age
        for row in r:
            cid, name, age = row[0], esc(row[1]), row[2]
            write(
                f'{{"nodeKey":"C-{cid}","label":"Customer",'
                f'"properties":{{"customerId":{cid},"name":"{name}","age":{age}}}}}\n'
            )
            n += 1
    close()
    return n


def convert_products(src: str, outdir: str, shard: int) -> int:
    write, close = shard_writer(outdir, "products", shard)
    n = 0
    with open(src, newline="") as fh:
        r = csv.reader(fh)
        next(r)  # header: productId,name
        for row in r:
            pid, name = row[0], esc(row[1])
            write(
                f'{{"nodeKey":"P-{pid}","label":"ProductGroup",'
                f'"properties":{{"productId":{pid},"name":"{name}"}}}}\n'
            )
            n += 1
    close()
    return n


def convert_cp(src: str, out: str, shard: int, limit: int, mode: str) -> dict:
    """cp.csv: customerId,productId,numPurchases,avgPrice"""
    counts = {"summary": 0, "has_summary": 0, "for_product_group": 0}

    w_sum, c_sum = shard_writer(os.path.join(out, "summary"), "summary", shard)
    if mode == "expanded":
        w_hs, c_hs = shard_writer(os.path.join(out, "rel_has_summary"), "part", shard)
        w_fp, c_fp = shard_writer(
            os.path.join(out, "rel_for_product_group"), "part", shard
        )

    with open(src, newline="") as fh:
        r = csv.reader(fh)
        next(r)
        for i, row in enumerate(r):
            if limit and i >= limit:
                break
            cid, pid, npur, avg = row[0], row[1], row[2], row[3]
            sk = f"S-{cid}-{pid}"

            if mode == "bridge":
                # Endpoint keys travel on the node row: the loader resolves them
                # from the small id map and creates node + both relationships in
                # one transaction, so this Summary never needs an id map entry.
                w_sum(
                    f'{{"nodeKey":"{sk}","label":"Summary","ownerKey":"C-{cid}",'
                    f'"startNode":"C-{cid}","endNode":"P-{pid}",'
                    f'"properties":{{"numPurchases":{npur},"avgPrice":{avg}}}}}\n'
                )
            else:
                w_sum(
                    f'{{"nodeKey":"{sk}","label":"Summary","ownerKey":"C-{cid}",'
                    f'"properties":{{"numPurchases":{npur},"avgPrice":{avg}}}}}\n'
                )
                w_hs(
                    f'{{"startNode":"C-{cid}","endNode":"{sk}",'
                    f'"type":"HAS_SUMMARY","properties":{{}}}}\n'
                )
                w_fp(
                    f'{{"startNode":"{sk}","endNode":"P-{pid}",'
                    f'"type":"FOR_PRODUCT_GROUP","properties":{{}}}}\n'
                )
                counts["has_summary"] += 1
                counts["for_product_group"] += 1
            counts["summary"] += 1

            if counts["summary"] % 1_000_000 == 0:
                print(f"  cp: {counts['summary']:,} rows", flush=True)

    c_sum()
    if mode == "expanded":
        c_hs()
        c_fp()
    return counts


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--src", required=True, help="directory holding the three CSVs")
    ap.add_argument("--out", required=True, help="output directory for JSONL")
    ap.add_argument(
        "--limit", type=int, default=0, help="cap cp.csv rows (0 = all 1e9)"
    )
    ap.add_argument("--shard", type=int, default=500_000, help="rows per output file")
    ap.add_argument("--mode", choices=["expanded", "bridge"], default="expanded")
    ap.add_argument(
        "--no-cp",
        action="store_true",
        help="convert customers and products only, leaving cp.csv alone "
        "(what bridge mode wants: the loader reads cp.csv directly)",
    )
    a = ap.parse_args()

    os.makedirs(a.out, exist_ok=True)
    print(f"mode={a.mode} shard={a.shard:,} limit={a.limit or 'all'}")

    n_c = convert_customers(
        os.path.join(a.src, "customers.csv"), os.path.join(a.out, "customer"), a.shard
    )
    print(f"  customers: {n_c:,}")

    n_p = convert_products(
        os.path.join(a.src, "products.csv"),
        os.path.join(a.out, "productgroup"),
        a.shard,
    )
    print(f"  products:  {n_p:,}")

    if a.no_cp:
        print("  cp.csv:    skipped (--no-cp) — bridge mode reads it directly")
        return 0

    counts = convert_cp(
        os.path.join(a.src, "cp.csv"), a.out, a.shard, a.limit, a.mode
    )
    print(f"  summary:   {counts['summary']:,}")
    if a.mode == "expanded":
        print(f"  HAS_SUMMARY:       {counts['has_summary']:,}")
        print(f"  FOR_PRODUCT_GROUP: {counts['for_product_group']:,}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
