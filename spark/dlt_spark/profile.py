"""Statistics that drive strategy.toml.

Spark's clear win over the single-process design (../PLAN.md §4): degree
histograms and cardinalities that needed bespoke Rust are one-line aggregations.

No Python UDFs — see the note in resolve.py.
"""

from __future__ import annotations

import json
import os
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dlt_spark import fsio
from dlt_spark.config import expand


def profile(
    spark: SparkSession, cfg: dict[str, Any], base: str, out_path: str
) -> dict[str, Any]:
    stats: dict[str, Any] = {"labels": {}, "types": {}}

    for src in cfg.get("nodes", []):
        files = expand(base, src["files"], spark)
        n = spark.read.json(files).count()
        stats["labels"][src["label"]] = {"rows": n}
        print(f"  {src['label']}: {n} rows")

    for src in cfg.get("relationships", []):
        files = expand(base, src["files"], spark)
        df = spark.read.json(files)
        sf = src.get("start_field", "startNode")
        ef = src.get("end_field", "endNode")

        total = df.count()
        if total == 0:
            continue

        # Degree distribution per side decides which side is the supernode-prone
        # one, and therefore which side to partition by (../PLAN.md §7 Layer 3).
        agg = (
            df.groupBy(ef)
            .count()
            .agg(
                F.max("count").alias("max_deg"),
                F.expr("percentile_approx(count, 0.999)").alias("p999_deg"),
                F.count("*").alias("distinct_end"),
            )
            .collect()[0]
        )
        distinct_start = df.select(sf).distinct().count()

        stats["types"][src["type"]] = {
            "rows": total,
            "distinct_start": distinct_start,
            "distinct_end": int(agg["distinct_end"]),
            "max_end_degree": int(agg["max_deg"]),
            "p999_end_degree": int(agg["p999_deg"] or 0),
        }
        print(
            f"  {src['type']}: {total} rows, "
            f"{distinct_start} distinct start / {agg['distinct_end']} distinct end, "
            f"max end-degree {agg['max_deg']}"
        )

    fsio.write_text(out_path, json.dumps(stats, indent=2), spark)
    return stats
