#!/usr/bin/env bash
# Provision a dedicated Ubuntu 24.04 host as GraphForge's self-hosted CI
# runner pool (#2426): Incus on a btrfs pool, a prebuilt runner image, one
# persistent cache volume per slot, and one systemd service per slot that runs
# each job in a fresh ephemeral container. Idempotent; run as root.
#
# Usage:
#   provision-host.sh --pool-device /dev/nvme1n1   # whole device for the pool
#   provision-host.sh --pool-size 1500GiB          # loop file on the root fs
#
# Environment (defaults in brackets):
#   GF_CI_ORG [CurateLabs]  GF_CI_REPO [graphforge]
#   GF_CI_SLOTS [one per 8 CPU threads, at least 1]  concurrent jobs
#   GF_CI_SLOT_MEMORY [85% of host memory / slots]   memory limit per job
# A job may use every CPU thread; slots only bound how many run at once. Cache
# volumes have no quota: runner-slot.sh prunes them by age and pool fill.
# The GitHub token (org "Self-hosted runners: read and write", or classic
# admin:org) must already be in /etc/gf-ci/github-token, mode 0600.
set -euo pipefail

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
org=${GF_CI_ORG:-CurateLabs}
repo=${GF_CI_REPO:-graphforge}
threads=$(nproc)
slots=${GF_CI_SLOTS:-$(( threads >= 16 ? threads / 8 : 1 ))}
memory_mib=$(( $(awk '/^MemTotal:/ {print $2}' /proc/meminfo) / 1024 ))
slot_memory=${GF_CI_SLOT_MEMORY:-$(( memory_mib * 85 / 100 / slots ))MiB}
group_name=graphforge-self-hosted
pool=gf-ci
token_file=/etc/gf-ci/github-token

pool_device="" pool_size=""
while (($#)); do
  case "$1" in
    --pool-device) pool_device=$2; shift 2 ;;
    --pool-size) pool_size=$2; shift 2 ;;
    *) echo "unknown argument: $1" >&2; exit 2 ;;
  esac
done
if [[ -z "$pool_device$pool_size" ]]; then
  echo "give --pool-device or --pool-size" >&2
  exit 2
fi
if ((EUID != 0)); then
  echo "run as root" >&2
  exit 1
fi
if [[ ! -s "$token_file" ]] || [[ "$(stat -c %a "$token_file")" != 600 ]]; then
  echo "$token_file must exist with mode 0600" >&2
  exit 1
fi

github() {
  curl --fail-with-body --silent --show-error \
    --header @<(printf 'Authorization: Bearer %s\n' "$(cat "$token_file")") \
    -H "Accept: application/vnd.github+json" \
    -H "X-GitHub-Api-Version: 2022-11-28" "$@"
}

apt-get update -q
DEBIAN_FRONTEND=noninteractive apt-get install -y -q incus btrfs-progs jq curl

# Incus: a btrfs pool, so a job's root filesystem passes the durable-storage
# admission in scripts/test_environment.py (ext4/xfs/btrfs on one volume).
if ! incus storage show "$pool" >/dev/null 2>&1; then
  if [[ -n "$pool_device" ]]; then
    incus storage create "$pool" btrfs source="$pool_device"
  else
    incus storage create "$pool" btrfs size="$pool_size"
  fi
fi
if ! incus network show incusbr0 >/dev/null 2>&1; then
  incus network create incusbr0 ipv4.address=auto ipv6.address=none
fi

# Nesting: manylinux maturin builds and some tests run Docker inside the job.
incus profile show gf-ci-runner >/dev/null 2>&1 || incus profile create gf-ci-runner
incus profile edit gf-ci-runner <<EOF
config:
  security.nesting: "true"
  security.syscalls.intercept.mknod: "true"
  security.syscalls.intercept.setxattr: "true"
  limits.memory: ${slot_memory}
  limits.processes: "65536"
description: GraphForge ephemeral CI job container
devices:
  root:
    path: /
    pool: ${pool}
    type: disk
  eth0:
    name: eth0
    network: incusbr0
    type: nic
EOF

for slot in $(seq 1 "$slots"); do
  volume=cache-slot-$slot
  if ! incus storage volume show "$pool" "$volume" >/dev/null 2>&1; then
    incus storage volume create "$pool" "$volume"
  fi
done

"$here/build-runner-image.sh"

# A runner group that only this repository can use. The repository is public,
# so the group must allow public repositories; the workflows keep fork pull
# requests off these runners (see docs/development/self-hosted-ci.md).
repo_id=$(github "https://api.github.com/repos/$org/$repo" | jq -r .id)
group_id=$(github "https://api.github.com/orgs/$org/actions/runner-groups?per_page=100" |
  jq -r --arg n "$group_name" '.runner_groups[] | select(.name == $n) | .id')
if [[ -z "$group_id" ]]; then
  group_id=$(github -X POST "https://api.github.com/orgs/$org/actions/runner-groups" \
    -d "$(jq -n --arg n "$group_name" --argjson r "$repo_id" \
      '{name: $n, visibility: "selected", selected_repository_ids: [$r],
        allows_public_repositories: true}')" | jq -r .id)
fi

install -d -m 0755 /usr/local/libexec/gf-ci
install -m 0755 "$here/runner-slot.sh" /usr/local/libexec/gf-ci/runner-slot.sh
install -m 0644 "$here/gf-ci-runner@.service" /etc/systemd/system/gf-ci-runner@.service
cat >/etc/gf-ci/runner.env <<EOF
GF_CI_ORG=$org
GF_CI_RUNNER_GROUP_ID=$group_id
GF_CI_POOL=$pool
GF_CI_IMAGE=gf-ci-runner
EOF
chmod 0644 /etc/gf-ci/runner.env

systemctl daemon-reload
for slot in $(seq 1 "$slots"); do
  systemctl enable --now "gf-ci-runner@$slot.service"
done
echo "provisioned $slots runner slots in runner group $group_name ($group_id)"
