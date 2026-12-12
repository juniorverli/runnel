#!/usr/bin/env bash
# Shared orchestration boundary. This is an accidental-use guard, not an auth token.
# runner.environment is supplied explicitly by the managed-runner workflow.
runnel_require_hosted_linux() {
  if [[ ${GITHUB_ACTIONS:-} != true || ${RUNNER_OS:-} != Linux ||
        ${RUNNEL_RUNNER_ENVIRONMENT:-} != github-hosted || $(uname -s) != Linux ]]; then
    echo 'Runnel container gate is hosted-only: requires a GitHub-managed Linux runner; local Docker/VM use is disabled.' >&2
    return 64
  fi
}
