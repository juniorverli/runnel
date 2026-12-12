#!/usr/bin/env bash
# Frees disk on a GitHub-hosted Linux runner before a job that builds the whole workspace.
#
# The workspace's debug test binaries, even without debug information, are larger than the free
# space of a hosted runner (about 14 GiB). This removes software that no Runnel job uses: the
# Android SDK, .NET, Haskell, PowerShell, Swift, the Azure CLI bundle, the hosted tool
# cache and the container images that are not in use. It keeps everything the jobs need: the Rust
# toolchain (installed by rustup under the home directory), Docker and the images of running
# containers, git and the system Python. Do not use it in a job that pulls an image before this
# step and runs it later without a service container: the unused images are removed.
#
# It prints `df -h /` before and after. It refuses to run anywhere but a GitHub-managed Linux
# runner, so a local run removes nothing. The workflow passes RUNNEL_RUNNER_ENVIRONMENT.
set -euo pipefail
here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=dev/scripts/ci-environment.sh
source "$here/ci-environment.sh"
runnel_require_hosted_linux

echo '== disk before'
df -h /

paths=(
  /usr/local/lib/android
  /usr/share/dotnet
  /opt/ghc
  /usr/local/.ghcup
  /usr/local/share/powershell
  /usr/share/swift
  /usr/local/share/boost
  /opt/hostedtoolcache
  /opt/az
  /usr/local/julia*
)
for path in "${paths[@]}"; do
  # The glob entry stays literal when nothing matches, and `rm -f` then ignores it.
  sudo rm -rf $path &
done
wait
# Images that no container uses. Running service containers keep theirs.
sudo docker image prune --all --force >/dev/null 2>&1 || true
sudo apt-get clean >/dev/null 2>&1 || true

echo '== disk after'
df -h /
