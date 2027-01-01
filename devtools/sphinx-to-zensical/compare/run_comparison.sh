#!/bin/bash
# Compare the Sphinx site with the Zensical site in /tmp/zd, and write the results to /tmp/cmp.
tools=$(cd "$(dirname "$0")/.." && pwd); mkdir -p /tmp/cmp; command rm -rf /tmp/cmp/old /tmp/cmp/new
"$tools/../../.pixi/envs/default/bin/python" -W ignore "$tools/compare/compare_sites.py" "$tools/sphinx-site" /tmp/zd/site /tmp/cmp
