# Self-hosted CI runners

GraphForge's Linux x86 CI runs on dedicated, self-hosted machines instead of
per-minute runner services (#2426). Every job runs in a fresh, ephemeral Incus
container that is destroyed when the job ends. Jobs select these runners with
the `gf-ovh` label.

## What runs where

| Runner | Jobs |
| --- | --- |
| `gf-ovh` (self-hosted) | Every Linux x86 job |
| Groundbox | Windows Storage, and the macOS, Windows, and arm64 release cells |
| `codspeed-macro` | The weekly CodSpeed walltime job |

## Host sizing

The pool runs one job per *slot*. A job may use every CPU thread on the host;
the slot count only limits how many jobs run at once. `provision-host.sh`
defaults to one slot per 8 threads (at least one), and gives each job 85% of
host memory divided by the slot count.

| Host | Slots | Notes |
| --- | --- | --- |
| 8 threads, 32 GiB, 500 GB NVMe | 1 | Minimum. A full Test Suite runs its Linux jobs one after another. |
| 16 threads, 64 GiB, 1 TB NVMe | 2 | Recommended per machine. |

Several small machines can join the same pool. Provision each one the same
way; their slots register in the same runner group.

Storage must be local NVMe or SSD. The Incus pool is btrfs, so a job's root
filesystem passes the durable-storage admission in
`scripts/test_environment.py`. Docker's overlayfs does not pass it, which is
why jobs do not run in Docker containers.

## Provisioning

On a fresh Ubuntu 24.04 host, as root:

1. Create a GitHub token that can manage the organization's self-hosted
   runners: a fine-grained token with the organization permission
   "Self-hosted runners: read and write", or a classic token with
   `admin:org`. Store it in `/etc/gf-ci/github-token` with mode `0600`.
2. Check out this repository and run
   `scripts/ci-host/provision-host.sh --pool-device /dev/<spare-disk>`, or
   `--pool-size <size>` to back the pool with a file on the root filesystem.

The script is idempotent. It installs Incus and creates:

- the btrfs pool;
- the `gf-ci-runner` container profile, with nesting enabled for Docker-based
  manylinux builds;
- one persistent cache volume per slot;
- the `gf-ci-runner` image, built by `scripts/ci-host/build-runner-image.sh`
  from Ubuntu 24.04 and a pinned, checksum-verified GitHub Actions runner;
- the `graphforge-self-hosted` runner group, limited to this repository;
- one `gf-ci-runner@<slot>` systemd service per slot.

To pick up a new runner release, update the version and SHA-256 in
`build-runner-image.sh`, then rerun it. Jobs that are already running keep
the image they started from.

## How a slot runs a job

`scripts/ci-host/runner-slot.sh`, run by `gf-ci-runner@<slot>.service`:

1. deletes any container this slot left behind after a crash;
2. requests a just-in-time runner configuration from GitHub; that runner
   accepts exactly one job;
3. creates an ephemeral container from `gf-ci-runner` and mounts the slot's
   cache volume at `/ci-cache` (exported to jobs as `GF_CI_CACHE`);
4. drops cache entries untouched for 7 days, and clears the whole volume when
   the pool is more than 85% full;
5. runs the job, then deletes the container. systemd starts the slot again.

## Fork pull requests

The repository is public, so anyone can open a pull request. Code from a fork
must never reach these hosts:

- the runner group admits only this repository;
- every self-hosted job in a `pull_request` workflow runs only when
  `github.event.pull_request.head.repo.full_name == github.repository`;
- the organization requires approval before workflows run for outside
  contributors.

The cache volume persists between jobs in a slot. Treat it as trusted only
because fork code never runs on these hosts.

## Operating

```bash
systemctl status 'gf-ci-runner@*'      # slot services
journalctl -u gf-ci-runner@1 -f        # one slot's log
incus list                             # running job containers
systemctl stop 'gf-ci-runner@*'        # drain: no new jobs; running jobs are cut off
```
