"""Read the *same* dlt.toml and model.json the Rust writer uses.

One config, two engines. If these ever diverge the two halves will silently plan
differently, so they deliberately share the files rather than each having their own.
"""

from __future__ import annotations

import json
from typing import Any

from dlt_spark import fsio

# tomllib is stdlib from Python 3.11. Older Databricks runtimes ship 3.10, so
# fall back to the `tomli` backport (identical API) with a clear message if
# neither is present.
try:
    import tomllib as _toml
except ModuleNotFoundError:  # pragma: no cover - runtime dependent
    try:
        import tomli as _toml  # type: ignore
    except ModuleNotFoundError:
        raise SystemExit(
            "no TOML parser: this needs Python 3.11+ (stdlib tomllib) or "
            "`pip install tomli` on older runtimes such as DBR <15.4"
        ) from None


def expand(base: str, patterns: list[str], spark=None) -> list[str]:
    """Expand config globs to concrete files, sorted for determinism.

    Resolved here rather than handed to Spark so an unmatched pattern fails
    immediately with a clear message instead of deep inside the query analyzer.
    Uses the Hadoop FileSystem for remote paths, so it works against object
    storage as well as a laptop.
    """
    out: list[str] = []
    for p in patterns:
        out.extend(fsio.glob(fsio.join(base, p), spark))
    if not out:
        raise SystemExit(f"no files matched {patterns} under {base}")
    return out


def load(config_path: str, spark=None) -> tuple[dict[str, Any], dict[str, Any], str]:
    """Return (cfg, model, base_dir).

    `base` is the directory holding the config; every relative path in it
    resolves against that, so the same config works locally and on a cluster as
    long as it sits alongside the data it references.
    """
    cfg = _toml.loads(fsio.read_text(config_path, spark))
    base = fsio.parent(config_path)

    model: dict[str, Any] = {}
    model_rel = cfg.get("run", {}).get("model")
    if model_rel:
        model_path = fsio.join(base, model_rel)
        if fsio.exists(model_path, spark):
            model = json.loads(fsio.read_text(model_path, spark))
    return cfg, model, base
