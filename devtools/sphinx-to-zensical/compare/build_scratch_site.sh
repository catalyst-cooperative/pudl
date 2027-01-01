#!/bin/bash
# Build the docs in a scratch copy at /tmp/zd, leaving the worktree's site/ alone.
# build_scratch_site.sh [WORKTREE]   The default is the worktree that this script is in.
repo=$(cd "$(dirname "$0")/../../.." && pwd); source=$(cd "${1:-$repo}" && pwd)
export PATH="$repo/.pixi/envs/default/bin:$PATH" PYTHONPATH=/tmp/zd/src
mkdir -p /tmp/zd
rsync -a --delete --exclude .pixi --exclude .git --exclude site --exclude .cache --exclude notebooks \
  --exclude /devtools --exclude .hypothesis "$source/" /tmp/zd/
cd /tmp/zd && python -m pudl.docs.build > /tmp/zd.log 2>&1 && NO_COLOR=1 zensical build --clean --strict >> /tmp/zd.log 2>&1
rc=$?; echo "rc=$rc"; tail -2 /tmp/zd.log; exit $rc
