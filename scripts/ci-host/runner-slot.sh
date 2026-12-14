#!/usr/bin/env bash
# One CI runner slot (#2426): mint a just-in-time runner that accepts exactly
# one job, run it in a fresh ephemeral Incus container with the slot's cache
# volume mounted at /ci-cache, destroy the container, repeat.
# Started by gf-ci-runner@<slot>.service.
set -euo pipefail

slot=${1:?slot number}
: "${GF_CI_ORG:?}" "${GF_CI_RUNNER_GROUP_ID:?}" "${GF_CI_POOL:?}" "${GF_CI_IMAGE:?}"
token_file=/etc/gf-ci/github-token
prefix="gf-ovh-$(hostname -s)-s${slot}"
# Cache entries untouched this long are dropped before a job starts, and the
# whole volume is cleared past this fill level.
cache_max_age_days=7
cache_max_percent=85

github() {
  curl --fail-with-body --silent --show-error \
    --header @<(printf 'Authorization: Bearer %s\n' "$(cat "$token_file")") \
    -H "Accept: application/vnd.github+json" \
    -H "X-GitHub-Api-Version: 2022-11-28" "$@"
}

# A container left by a crash or a host reboot is never reused.
for stale in $(incus list --format csv --columns n | grep "^${prefix}-" || true); do
  incus delete --force "$stale" || true
done

name="${prefix}-$(date +%s)"
jit=$(github -X POST "https://api.github.com/orgs/${GF_CI_ORG}/actions/runners/generate-jitconfig" \
  -d "$(jq -n --arg n "$name" --argjson g "$GF_CI_RUNNER_GROUP_ID" \
    '{name: $n, runner_group_id: $g, work_folder: "_work",
      labels: ["self-hosted", "linux", "x64", "gf-ovh"]}')" |
  jq -r .encoded_jit_config)

jit_file=""
trap 'rm -f "$jit_file"; incus delete --force "$name" >/dev/null 2>&1 || true' EXIT
incus init "$GF_CI_IMAGE" "$name" --ephemeral -p default -p gf-ci-runner
incus storage volume attach "$GF_CI_POOL" "cache-slot-${slot}" "$name" /ci-cache
incus start "$name"

for _ in $(seq 60); do
  incus exec "$name" -- getent hosts github.com >/dev/null 2>&1 && break
  sleep 1
done

# shellcheck disable=SC2016 # expands inside the container
incus exec "$name" --env MAX_AGE="$cache_max_age_days" --env MAX_PCT="$cache_max_percent" \
  -- bash -euo pipefail -c '
    chown runner:runner /ci-cache
    find /ci-cache -mindepth 1 -maxdepth 1 -mtime "+$MAX_AGE" -exec rm -rf {} +
    used=$(df --output=pcent /ci-cache | tail -1 | tr -dc 0-9)
    if (( used > MAX_PCT )); then find /ci-cache -mindepth 1 -maxdepth 1 -exec rm -rf {} +; fi'

jit_file=$(mktemp)
printf '%s' "$jit" >"$jit_file"
incus file push --uid 1001 --gid 1001 --mode 0400 "$jit_file" "$name/home/runner/jitconfig"
rm -f "$jit_file"
# GitHub ends the job at its own timeout-minutes; this bounds a wedged runner.
# shellcheck disable=SC2016 # expands inside the container
timeout 7h incus exec "$name" --user 1001 --group 1001 --cwd /home/runner/actions-runner \
  --env HOME=/home/runner -- bash -c \
  'exec ./run.sh --jitconfig "$(cat /home/runner/jitconfig)"' || true
