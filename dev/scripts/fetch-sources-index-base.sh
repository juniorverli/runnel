#!/usr/bin/env bash
# Make the published index of the base branch readable in a hosted checkout.
#
#   dev/scripts/fetch-sources-index-base.sh [BRANCH]     # BRANCH defaults to main
#
# actions/checkout fetches the commit under test and nothing else, so `origin/main` does not exist
# in the job. The test the_published_entries_of_the_base_index_are_unchanged
# (runnel/core/tests/shipped_sources.rs) compares sources/index.json with the one of `origin/main`:
# a published version never changes. With CI set that test fails when it cannot read the base, so a
# job that runs it fetches the branch first, with this script. It fetches one commit, no history and
# no tags, and shows the index at the end, so a missing branch or a missing index stops the job here
# with the reason and not later inside a test.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='usage: dev/scripts/fetch-sources-index-base.sh [BRANCH]'
[[ $# -le 1 ]] || { echo "$usage" >&2; exit 64; }
branch=${1:-main}
[[ $branch =~ ^[A-Za-z0-9._/-]+$ ]] || { echo "$usage: not a branch name: $branch" >&2; exit 64; }
git fetch --no-tags --depth=1 origin "+refs/heads/$branch:refs/remotes/origin/$branch"
git show "origin/$branch:sources/index.json" >/dev/null
echo "origin/$branch holds sources/index.json: the published entries are compared with it."
