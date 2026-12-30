#!/usr/bin/env bash
# Build the deployable Spark artifact.
#
# Output: dist/dlt_spark.zip  — ship with --py-files
#         dist/main.py        — the spark-submit entry point
#
# There is no JAR and no compile step. The Spark half is pure PySpark with no
# Python UDFs, so it plans in Python and executes entirely in the JVM; see the
# header of dlt_spark/resolve.py.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DIST="$HERE/dist"
rm -rf "$DIST"; mkdir -p "$DIST"

# Build from a neutral cwd: on macOS, ~/Documents is TCC-restricted and Python
# cannot use it as an import path or working directory.
cd /tmp
python3 - "$HERE" "$DIST" <<'PY'
import os, sys, zipfile
here, dist = sys.argv[1], sys.argv[2]
src = os.path.join(here, "dlt_spark")
names = sorted(f for f in os.listdir(src) if f.endswith(".py"))
out = os.path.join(dist, "dlt_spark.zip")
with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
    for f in names:
        z.write(os.path.join(src, f), f"dlt_spark/{f}")
print(f"built {out} ({os.path.getsize(out)} bytes): {', '.join(names)}")
PY
cp "$HERE/dlt_spark/main.py" "$DIST/main.py"
echo "built $DIST/main.py"
echo
echo "deploy with:"
echo "  spark-submit --py-files $DIST/dlt_spark.zip $DIST/main.py --config <dlt.toml> resolve"
