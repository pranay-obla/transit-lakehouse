#!/usr/bin/env bash
# Assemble the static site into build/.
#
# There is no bundler and no transform step. The dashboard page runs the
# repository's own Python in the browser via stlite, so this script only
# *copies* files — it never rewrites them. If it did, the claim that the
# deployed dashboard runs the same module as the local stack would stop
# being true, and that claim is the whole point of serving/queries.py.
#
# Used by vercel.json as the build command, and runnable locally:
#
#     bash scripts/build_site.sh && python3 -m http.server -d build 8000
#
set -euo pipefail
cd "$(dirname "$0")/.."

OUT=build
rm -rf "$OUT"
mkdir -p "$OUT/app/serving"

# the two pages and the standalone copy of the diagram
cp site/index.html site/dashboard.html site/architecture.svg "$OUT/"
# screenshots the hero shows; site/img is a symlink to this for local viewing
cp -R docs/img "$OUT/img"

# the Python the browser will execute, at the paths it expects:
# backends.py resolves SNAPSHOT_DIR relative to its own __file__, so the
# snapshot has to sit at serving/snapshot/ inside the virtual filesystem.
cp streamlit_app.py "$OUT/app/"
cp serving/__init__.py serving/queries.py serving/backends.py serving/dashboard.py \
   "$OUT/app/serving/"
cp -R serving/snapshot "$OUT/app/serving/snapshot"

# Stamp the deploy into the dashboard's file URLs (see BUILD in
# dashboard.html). Vercel provides the commit; locally, git; else a time.
# Written portably: macOS and Linux disagree about sed -i.
BUILD="${VERCEL_GIT_COMMIT_SHA:-$(git rev-parse HEAD 2>/dev/null || date +%s)}"
BUILD="${BUILD:0:12}"
sed "s/__BUILD__/$BUILD/" site/dashboard.html > "$OUT/dashboard.html"

# export_snapshot.py is deliberately not copied: it talks to Trino and is
# useless in a browser. Nothing the dashboard imports reaches for it.

echo "build/ assembled:"
echo "  pages     $(find "$OUT" -maxdepth 1 -name '*.html' | wc -l | tr -d ' ')"
echo "  python    $(find "$OUT/app" -name '*.py' | wc -l | tr -d ' ') files"
echo "  snapshot  $(find "$OUT/app/serving/snapshot" -name '*.parquet' | wc -l | tr -d ' ') parquet, $(du -sh "$OUT/app/serving/snapshot" | cut -f1 | tr -d ' ')"
echo "  total     $(du -sh "$OUT" | cut -f1 | tr -d ' ')"
