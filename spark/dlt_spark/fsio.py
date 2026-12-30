"""Filesystem access that works on a cluster, not just a laptop.

Python's `open()` and `glob` only see the local filesystem. On a managed cluster
the config, inputs, id map and outputs all live on object storage —
`abfss://`, `s3a://`, `dbfs:/`, `gs://` — and those calls silently fail or return
nothing.

Everything here routes through the **Hadoop FileSystem API** via py4j, which is
exactly what Spark itself uses, so any scheme the cluster can read is supported
with no extra dependencies and no cloud SDKs. Local paths take a plain-Python
fast path so `plan` and `check` still work without a Spark session.
"""

from __future__ import annotations

import os
import re

# A scheme like abfss:// or s3a://, but not a Windows drive letter.
_SCHEME = re.compile(r"^[a-zA-Z][a-zA-Z0-9+.-]{1,}://|^dbfs:/")


def is_remote(path: str) -> bool:
    """True when the path needs the Hadoop FileSystem rather than `open()`."""
    return bool(_SCHEME.match(path)) and not path.startswith("file://")


def local_path(path: str) -> str:
    """Strip a `file://` scheme so Python's own IO can handle it."""
    return path[7:] if path.startswith("file://") else path


def _fs(spark, path: str):
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    jpath = jvm.org.apache.hadoop.fs.Path(path)
    return jpath.getFileSystem(conf), jpath, jvm


def hadoop_read_text(spark, path: str) -> str:
    """Hadoop FileSystem read. Used for every remote scheme; exposed so it can
    be tested against `file://` without a cloud account."""
    fs, jpath, jvm = _fs(spark, path)
    stream = fs.open(jpath)
    try:
        return jvm.org.apache.commons.io.IOUtils.toString(
            stream, jvm.java.nio.charset.StandardCharsets.UTF_8
        )
    finally:
        stream.close()


def hadoop_write_text(spark, path: str, content: str) -> None:
    fs, jpath, _ = _fs(spark, path)
    out = fs.create(jpath, True)  # overwrite
    try:
        out.write(bytearray(content, "utf-8"))
    finally:
        out.close()


def hadoop_glob(spark, pattern: str) -> list[str]:
    fs, jpath, _ = _fs(spark, pattern)
    statuses = fs.globStatus(jpath)
    if statuses is None:
        return []
    return sorted(str(s.getPath().toString()) for s in statuses)


def read_text(path: str, spark=None) -> str:
    if not is_remote(path):
        with open(local_path(path)) as fh:
            return fh.read()
    if spark is None:
        raise SystemExit(
            f"reading {path} needs a Spark session (remote path). "
            "Use a local path for commands that do not start one."
        )
    return hadoop_read_text(spark, path)


def write_text(path: str, content: str, spark=None) -> None:
    if not is_remote(path):
        lp = local_path(path)
        os.makedirs(os.path.dirname(os.path.abspath(lp)), exist_ok=True)
        with open(lp, "w") as fh:
            fh.write(content)
        return
    if spark is None:
        raise SystemExit(f"writing {path} needs a Spark session (remote path)")
    hadoop_write_text(spark, path, content)


def exists(path: str, spark=None) -> bool:
    if not is_remote(path):
        return os.path.exists(local_path(path))
    if spark is None:
        return False
    fs, jpath, _ = _fs(spark, path)
    return bool(fs.exists(jpath))


def glob(pattern: str, spark=None) -> list[str]:
    """Expand a glob on local *or* remote storage.

    Hadoop's `globStatus` is what Spark uses internally, so the semantics match
    what the data sources would have done — but resolving here means an
    unmatched pattern fails immediately with a clear message instead of deep
    inside the query analyzer.
    """
    if not is_remote(pattern):
        import glob as _g

        return sorted(_g.glob(local_path(pattern)))
    if spark is None:
        raise SystemExit(f"expanding {pattern} needs a Spark session (remote path)")
    return hadoop_glob(spark, pattern)


def join(base: str, rel: str) -> str:
    """Join that does not mangle a URI scheme the way os.path.join can."""
    if _SCHEME.match(rel) or os.path.isabs(rel):
        return rel
    if is_remote(base):
        return base.rstrip("/") + "/" + rel.lstrip("/")
    return os.path.join(base, rel)


def parent(path: str) -> str:
    if is_remote(path):
        return path.rstrip("/").rsplit("/", 1)[0]
    return os.path.dirname(os.path.abspath(local_path(path))) or "."
