#!/usr/bin/env bash
# Build the Incus image every CI job container starts from (#2426), then
# replace the `gf-ci-runner` alias. Running jobs keep the image they started
# from. Run as root; provision-host.sh calls it, and it can be rerun alone to
# pick up a new runner release or base packages.
set -euo pipefail

# Pinned GitHub Actions runner release and the SHA-256 GitHub publishes for it.
runner_version=2.339.0
runner_sha256=f0838d46be1acab720e7d01fdb60ff7b3b5b6c763c3de9d045aadfcbbb4a1599

builder=gf-ci-image-build
incus delete --force "$builder" >/dev/null 2>&1 || true
incus launch images:ubuntu/24.04 "$builder" -p default -p gf-ci-runner
trap 'incus delete --force "$builder" >/dev/null 2>&1 || true' EXIT

for _ in $(seq 60); do
  incus exec "$builder" -- getent hosts github.com >/dev/null 2>&1 && break
  sleep 2
done

incus exec "$builder" --env RUNNER_VERSION="$runner_version" \
  --env RUNNER_SHA256="$runner_sha256" -- bash -euo pipefail -s <<'SETUP'
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
# The packages GitHub's Ubuntu image provides that the workflows rely on
# without installing them: compilers, clang (aarch64 cross builds), Docker
# (manylinux maturin), GNU time (peak-RSS steps), findmnt (test admission).
apt-get install -y -q --no-install-recommends \
  build-essential clang lld pkg-config libssl-dev git git-lfs curl wget \
  ca-certificates gnupg jq unzip zip xz-utils zstd python3 python3-venv \
  python3-pip sudo docker.io time util-linux file rsync openssh-client
useradd --create-home --shell /bin/bash --uid 1001 runner
usermod -aG docker runner
echo 'runner ALL=(ALL) NOPASSWD:ALL' >/etc/sudoers.d/runner
chmod 0440 /etc/sudoers.d/runner
systemctl enable docker

home=/home/runner/actions-runner
mkdir -p "$home"
archive="actions-runner-linux-x64-${RUNNER_VERSION}.tar.gz"
curl --fail --location --silent --show-error --output "/tmp/$archive" \
  "https://github.com/actions/runner/releases/download/v${RUNNER_VERSION}/${archive}"
echo "${RUNNER_SHA256}  /tmp/${archive}" | sha256sum --check
tar -xzf "/tmp/$archive" -C "$home"
rm "/tmp/$archive"
"$home/bin/installdependencies.sh"
# Exposed to every job: the slot's persistent cache volume.
echo "GF_CI_CACHE=/ci-cache" >"$home/.env"
mkdir -p /ci-cache
chown -R runner:runner /home/runner /ci-cache
apt-get clean
rm -rf /var/lib/apt/lists/*
SETUP

incus stop "$builder"
incus image alias delete gf-ci-runner-next >/dev/null 2>&1 || true
incus publish "$builder" --alias gf-ci-runner-next
fingerprint=$(incus image info gf-ci-runner-next | awk '/^Fingerprint:/ {print $2}')
old=$(incus image info gf-ci-runner 2>/dev/null | awk '/^Fingerprint:/ {print $2}' || true)
incus image alias delete gf-ci-runner >/dev/null 2>&1 || true
incus image alias create gf-ci-runner "$fingerprint"
incus image alias delete gf-ci-runner-next
if [[ -n "$old" && "$old" != "$fingerprint" ]]; then
  incus image delete "$old" || true
fi
echo "gf-ci-runner -> $fingerprint (actions runner $runner_version)"
