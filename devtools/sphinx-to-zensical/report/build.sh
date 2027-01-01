#!/bin/bash
# Rebuild the docs, compare them with the last Sphinx build, and export the report.
# build.sh [--report-only]   Only export the report, after editing its text or follow_ups.toml.
set -e
here=$(cd "$(dirname "$0")" && pwd); tools=$(dirname "$here"); repo=$(cd "$here/../../.." && pwd)
if [ "$1" != "--report-only" ]; then
  python="$repo/.pixi/envs/default/bin/python -W ignore"
  bash "$tools/compare/build_scratch_site.sh"
  mkdir -p /tmp/cmp
  $python "$tools/compare/compare_sites.py" "$tools/sphinx-site" /tmp/zd/site /tmp/cmp
  $python "$here/prepare_data.py" /tmp/cmp/summary.json "$tools/sphinx-site" /tmp/zd/site "$repo" "$here/report_data.json"
fi
"$repo/.pixi/envs/dev/bin/marimo" export html --no-include-code --force "$here/conversion_report.py" -o "$tools/conversion-report.html"
