"""dlt-spark CLI.

    spark-submit dlt_spark/main.py --config <dlt.toml> <command>

Commands:
    profile   measure degree distributions and cardinalities -> profile.json
    plan      print the wave plan derived from model.json (no Spark session)
    resolve   join relationships against the id map -> partitioned Parquet
    check     verify the no-UDF constraint still holds
"""

from __future__ import annotations

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dlt_spark import config as cfgmod  # noqa: E402
from dlt_spark import fsio  # noqa: E402
from dlt_spark import profile as profmod  # noqa: E402
from dlt_spark import resolve as resmod  # noqa: E402


def _session(name: str, master: str | None):
    from pyspark.sql import SparkSession

    b = SparkSession.builder.appName(name)
    if master:
        b = b.master(master)
    # Correctness settings. Spark only writes files here, so its commit protocol
    # already handles retry and speculation — but partition assignment feeds the
    # writer's batch identity, so keep it deterministic.
    b = b.config("spark.sql.shuffle.partitions", "200")
    b = b.config("spark.ui.showConsoleProgress", "false")
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s


def main() -> int:
    ap = argparse.ArgumentParser(prog="dlt-spark")
    ap.add_argument("--config", required=True, help="path to dlt.toml")
    ap.add_argument("--master", default=None, help="override Spark master")
    ap.add_argument(
        "--out",
        default=None,
        help="output root (default: storage.resolved_dir from the config)",
    )
    ap.add_argument("command", choices=["profile", "plan", "resolve", "check"])
    args = ap.parse_args()

    needs_session = args.command in ("profile", "resolve")
    spark = _session(f"dlt-{args.command}", args.master) if needs_session else None

    # A remote config (abfss://, s3a://, dbfs:/) can only be read through the
    # Hadoop FileSystem, which needs the session. Local configs work either way.
    cfg, model, base = cfgmod.load(args.config, spark)

    if args.command == "check":
        from dlt_spark import profile as _p  # noqa: F401
        bad = resmod.check_no_udfs()
        if bad:
            print("Python UDFs found — these break the performance guarantee:")
            for b in bad:
                print("  " + b)
            return 1
        print("no Python UDFs: DataFrame ops execute entirely in the JVM")
        return 0

    if args.command == "plan":
        plans = resmod.plan_waves(cfg, model)
        wave = None
        for p in plans:
            if p["wave"] != wave:
                wave = p["wave"]
                kind = (
                    "owned — grouped by owner, co-scheduled, zero contention"
                    if p["partition_by"] == "owner"
                    else "shared-facing — partitioned by dimension side"
                )
                print(f"\nwave {wave}: {kind}")
            print(
                f"  {p['type']:<18} partition_by={p['partition_by']:<6} "
                f"partitions={p['partitions']:<4} {p['reason']}"
            )
        print()
        return 0

    try:
        if args.command == "profile":
            out = fsio.join(base, "profile.json")
            print("profiling:")
            profmod.profile(spark, cfg, base, out)
            print(f"\nwrote {out}")
        elif args.command == "resolve":
            out_root = args.out or fsio.join(
                base, cfg.get("storage", {}).get("resolved_dir", "state/resolved")
            )
            print("resolving:")
            m = resmod.resolve(spark, cfg, model, base, out_root)
            total = sum(t["rows"] for t in m["types"].values())
            dang = sum(t["dangling"] for t in m["types"].values())
            print(f"\nresolve complete: {total} rows, {dang} dangling -> {out_root}")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
