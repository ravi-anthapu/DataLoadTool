# Example: customer / product-group at 1e9 rows

A worked example of Model 1 from [`../../pre_plan_context.md`](../../pre_plan_context.md):

```
(Customer)-[:HAS_SUMMARY]->(Summary)-[:FOR_PRODUCT_GROUP]->(ProductGroup)
```

with one `Summary` per (customer, product group) pair — 1,000,000 customers,
10,000 product groups, **1,000,000,000 summaries**.

| file | what it is |
|---|---|
| `dlt-aura.toml` | full-scale config for Neo4j Aura, using bridge mode |
| `model.json` | the data model: ownership, dimensions, property schemas |
| `AURA-RUNBOOK.md` | the load sequence, monitoring, resume behaviour |
| `AWS-RUNBOOK.md` | provisioning an EC2 writer host, end to end |

## The source data is not in this repository

The dataset is 18 GB of CSV (`customers.csv`, `products.csv`, `cp.csv`) and is not
distributed here. The configs expect it at `test_data/customer_product_group/`
relative to the repository root.

`cp.csv` is deliberately **not** converted to JSONL — bridge mode reads the CSV
directly. Converting it would produce ~286 GB of intermediate files for no benefit.
Only the two small node files need converting:

```bash
python3 tools/cpg_to_jsonl.py \
  --src test_data/customer_product_group \
  --out test_data/cpg_jsonl \
  --no-cp
```

To try the pipeline without that dataset, generate synthetic data instead —
see [`../../USAGE.md`](../../USAGE.md):

```bash
dlt gen --out testrun/data --patients 25000 --encounters 8 --diagnoses 60
```

## Why this example matters

It is the case that forced **bridge mode**: a naive load needs the Summary node's id in
the key→id map, which at 1e9 rows is ~100 GB of RAM. Creating the node and both its
relationships in one statement keeps the map at ~1.01M entries — about 0.1 GB — and
collapses three passes into one.

Measured at 100,000 rows/s (300,000 entities/s) with zero retries on a 2M-row slice.
