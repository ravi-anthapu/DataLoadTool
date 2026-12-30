"""Phase 3: resolve relationship endpoint keys to node ids, partition, sort.

This is the job Spark exists for in the hybrid (../PLAN.md §1): a multi-billion-row
equi-join that scales horizontally, which the single-process loader would otherwise
have to do out-of-core.

PERFORMANCE CONSTRAINT — read before editing
--------------------------------------------
**No Python UDFs, anywhere in this file.**

Every operation below is native Spark SQL, so it is planned in Python once and then
executed entirely in the JVM — no per-row Python involvement, and therefore no
performance difference versus a Scala implementation. A single Python UDF would
reintroduce JVM->Python->JVM serialisation per row and cost 10-100x on the hot path.

If a transformation seems to need a UDF, express it with `pyspark.sql.functions`
instead. `check_no_udfs()` below is a crude guard against regression.

Spark never connects to Neo4j (../PLAN.md §1, the boundary rule), so the Neo4j Python
driver is never loaded and its overhead is irrelevant here.
"""

from __future__ import annotations

import json
import os
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dlt_spark import fsio
from dlt_spark.config import expand


def resolve(
    spark: SparkSession,
    cfg: dict[str, Any],
    model: dict[str, Any],
    base: str,
    out_root: str,
) -> dict[str, Any]:
    """Join relationship rows against the id map and write partitioned Parquet."""
    id_map = _load_id_map(spark, cfg, base)
    owners = _load_owner_map(spark, cfg, base)

    plans = plan_waves(cfg, model)
    # Carry the writer's id map generation through the handoff. Element ids are
    # reused after deletion, so this token is the only reliable way for the
    # writer to detect that resolved output was built against a previous load.
    manifest: dict[str, Any] = {
        "idmap_generation": _idmap_generation(cfg, base, spark),
        "types": {},
    }

    # Spark's own `mode("overwrite")` handles per-type replacement; no manual
    # cleanup, which would not work on object storage anyway.

    for p in plans:
        rel_type = p["type"]
        src = next(r for r in cfg["relationships"] if r["type"] == rel_type)
        files = expand(base, src["files"], spark)

        rows = spark.read.json(files)
        total_in = rows.count()
        if total_in == 0:
            continue

        start_f = src.get("start_field", "startNode")
        end_f = src.get("end_field", "endNode")
        props_f = src.get("props_field", "properties")

        # Two-sided equi-join. This is the whole point of running on Spark.
        joined = (
            rows.join(
                id_map.alias("s"),
                rows[start_f] == F.col("s.node_key"),
                "left",
            )
            .join(
                id_map.alias("e"),
                rows[end_f] == F.col("e.node_key"),
                "left",
            )
        )

        resolved = joined.filter(
            F.col("s.element_id").isNotNull() & F.col("e.element_id").isNotNull()
        )
        dangling = total_in - resolved.count()

        # Partition key: for an owned type, the owning root; otherwise the hot
        # side. Disjoint partitions are what make concurrent writes contention
        # free (../PLAN.md §7).
        if p["partition_by"] == "owner":
            resolved = resolved.join(
                owners.alias("o"),
                resolved[start_f] == F.col("o.node_key"),
                "left",
            )
            # A node with no declared owner is its own root.
            part_key = F.coalesce(F.col("o.owner_key"), resolved[start_f])
        elif p["partition_by"] == "start":
            part_key = F.col("s.element_id")
        else:
            part_key = F.col("e.element_id")

        n_parts = int(p["partitions"])

        # Spark's JSON inference *drops* a column whose every value is an empty
        # object, because there is no struct to infer. That is not a problem to
        # work around — it is exactly the `none` property shape from ../PLAN.md §6,
        # detected for free. Property-less types then carry two id columns only,
        # which is the fast path the plan calls for.
        has_props = props_f in rows.columns
        props_col = (
            F.to_json(F.col(props_f)).alias("props")
            if has_props
            # Properties are flattened to a JSON string once, here, so the writer
            # never parses JSON on its hot path.
            else F.lit(None).cast("string").alias("props")
        )

        out = resolved.select(
            F.col("s.element_id").alias("s"),
            F.col("e.element_id").alias("e"),
            props_col,
            F.pmod(F.hash(part_key), F.lit(n_parts)).alias("part"),
            F.lit(int(p["wave"])).alias("wave"),
        )

        # Consistent global lock-acquisition order: always touch the lower id
        # first. Same sort that makes batches reproducible (../PLAN.md §6).
        out = out.repartition(n_parts, F.col("part")).sortWithinPartitions(
            F.least(F.col("s"), F.col("e")),
            F.greatest(F.col("s"), F.col("e")),
        )

        dest = fsio.join(out_root, rel_type)
        out.write.mode("overwrite").partitionBy("wave", "part").parquet(dest)

        written = total_in - dangling
        manifest["types"][rel_type] = {
            "wave": p["wave"],
            "partition_by": p["partition_by"],
            "partitions": n_parts,
            "rows": written,
            "dangling": dangling,
            "property_shape": "uniform" if has_props else "none",
            "reason": p["reason"],
        }
        print(
            f"  {rel_type}: {written} rows -> wave {p['wave']}, "
            f"{n_parts} partitions by {p['partition_by']}"
            + ("" if has_props else ", no properties (fast path)")
            + (f", {dangling} dangling" if dangling else "")
        )

    fsio.write_text(
        fsio.join(out_root, "manifest.json"), json.dumps(manifest, indent=2), spark
    )
    return manifest


def plan_waves(cfg: dict[str, Any], model: dict[str, Any]) -> list[dict[str, Any]]:
    """Classify each relationship type as owned or shared-facing.

    Mirrors `rust/src/planner.rs` exactly — same model file, same rules, so both
    engines produce the same plan. Kept deliberately small for that reason.
    """
    nodes = {n["label"]: n for n in model.get("nodes", [])}
    rels = {r["type"]: r for r in model.get("relationships", [])}
    partitions = max(int(cfg.get("concurrency", {}).get("rel_workers", 4)) * 4, 4)

    def root_of(label: str) -> str | None:
        cur, seen = label, 0
        while seen < 16:
            d = nodes.get(cur)
            if d is None or d.get("dimension"):
                return None
            owner = d.get("owner")
            if not owner:
                return cur
            cur, seen = owner["from"], seen + 1
        return None

    out = []
    for src in cfg["relationships"]:
        t = src["type"]
        rd = rels.get(t, {})
        s_root = root_of(rd.get("startLabel", ""))
        e_root = root_of(rd.get("endLabel", ""))
        owned = s_root is not None and s_root == e_root

        if owned:
            out.append(
                {
                    "type": t,
                    "wave": 1,
                    "partition_by": "owner",
                    "partitions": partitions,
                    "reason": f"both endpoints owned by {s_root}; "
                    "zero contention by construction",
                }
            )
        else:
            hot = rd.get("hotSide", "end")
            dim = rd.get("endLabel" if hot == "end" else "startLabel", "")
            out.append(
                {
                    "type": t,
                    "wave": 2,
                    "partition_by": "start" if hot == "start" else "end",
                    "partitions": partitions,
                    "reason": f"shared dimension {dim}; partition by the hot side "
                    "to keep each supernode on one worker",
                }
            )
    out.sort(key=lambda p: (p["wave"], p["type"]))
    return out


def _idmap_generation(cfg: dict[str, Any], base: str, spark=None) -> str | None:
    """Read the token the writer wrote beside its id map."""
    id_map = cfg.get("storage", {}).get("id_map", "state/idmap.tsv")
    stem, _, _ = id_map.rpartition(".")
    path = fsio.join(base, (stem or id_map) + ".generation")
    if not fsio.exists(path, spark):
        print(f"  warning: no id map generation token at {path}")
        return None
    return fsio.read_text(path, spark).strip()


def _load_id_map(spark: SparkSession, cfg: dict[str, Any], base: str) -> DataFrame:
    """The key->elementId map produced by the writer's node phase.

    TSV rather than Parquet because that is what the Rust loader emits today;
    the handoff format is an implementation detail of the two sides agreeing.
    """
    path = fsio.join(base, cfg.get("storage", {}).get("id_map", "state/idmap.tsv"))
    if not fsio.exists(path, spark):
        raise SystemExit(
            f"id map not found at {path}\n"
            "Run the writer's node phase first:  dlt --config <cfg> load-nodes"
        )
    return (
        spark.read.option("sep", "\t")
        .csv(path)
        .toDF("node_key", "element_id")
        .repartition(200, F.col("node_key"))
        .cache()
    )


def _load_owner_map(spark: SparkSession, cfg: dict[str, Any], base: str) -> DataFrame:
    """node_key -> owning root key, from sources declaring an `owner_field`.

    This is what makes owner-grouped partitioning a column read rather than a
    distributed connected-components computation (../PLAN.md §5).
    """
    frames = []
    for src in cfg.get("nodes", []):
        of = src.get("owner_field")
        if not of:
            continue
        files = expand(base, src["files"], spark)
        df = spark.read.json(files)
        frames.append(
            df.select(
                F.col(src.get("key_field", "nodeKey")).alias("node_key"),
                F.col(of).alias("owner_key"),
            )
        )
    if not frames:
        return spark.createDataFrame([], "node_key string, owner_key string")
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out.cache()


def check_no_udfs() -> list[str]:
    """Regression guard for the constraint at the top of this file.

    Uses `inspect` rather than reading a path, so it works when the package is
    shipped as a zip via `--py-files` — which is how it runs on a cluster.
    """
    import inspect
    import sys

    # Built by concatenation so the detector cannot match its own source.
    tokens = ("u" + "df(", "@u" + "df", "pandas_" + "udf")

    bad = []
    for name in ("dlt_spark.resolve", "dlt_spark.profile"):
        mod = sys.modules.get(name)
        if mod is None:
            continue
        for i, line in enumerate(inspect.getsource(mod).splitlines(), 1):
            s = line.strip()
            if s.startswith("#") or s.startswith('"'):
                continue
            if any(tok in s for tok in tokens):
                bad.append(f"{name}:{i}: {s}")
    return bad
