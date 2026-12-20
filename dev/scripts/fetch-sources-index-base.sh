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
# no tags.
#
# Two cases look alike and are not:
#   - the branch cannot be fetched: nothing can be compared, the fetch fails and so does this script;
#   - the branch is fetched and holds no sources/index.json (a base from before the index existed):
#     nothing was published, so the script says so and succeeds, and the test passes with a note.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='usage: dev/scripts/fetch-sources-index-base.sh [BRANCH]'
[[ $# -le 1 ]] || { echo "$usage" >&2; exit 64; }
branch=${1:-main}
[[ $branch =~ ^[A-Za-z0-9._/-]+$ ]] || { echo "$usage: not a branch name: $branch" >&2; exit 64; }
git fetch --no-tags --depth=1 origin "+refs/heads/$branch:refs/remotes/origin/$branch"
# `git ls-tree` succeeds on a readable commit and prints the path only when the tree has it, so an
# absent index is told apart from an unreadable branch (`git show` fails with 128 for both).
listed=$(git ls-tree --name-only "origin/$branch" -- sources/index.json)
if [[ -z $listed ]]; then
  echo "origin/$branch holds no sources/index.json: nothing was published there, so no published entry is compared."
else
  git show "origin/$branch:sources/index.json" >/dev/null
  echo "origin/$branch holds sources/index.json: the published entries are compared with it."
fi
