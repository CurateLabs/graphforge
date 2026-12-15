"""Climb one GDC suite's scorecard ladder on the OVHC-AGENCY host (#952, #1893).

One rung: acquire the pinned archive from the dataset cache, then three
BenchExec runs on the work root, one per phase:

1. ``convert``: ``graphforge-benchmark-gdc-scorecard convert`` to import Parquet;
2. ``load``: ``gf import-session`` begin/register/validate/commit;
3. ``query``: ``gf storage-attribution``, then the query driver, which reopens
   the project, reconciles every per-label and per-type count with the rung's
   expected-counts document and times each query with the driver clock.

The expected counts come from the suite's count ladder (``gdc_rung_inputs``).
The driver's written results are then checked against the pinned reference
with the suite's matching rule. A Graphalytics rung also holds the archive's
``.properties`` to the ladder before converting, and derives its reference
from the archive's own reference outputs (``gdc_graphalytics_scorecard``).
Finally the rung workspace is reclaimed by
path and the work root is inventoried; a rung only passes with an empty
inventory.

Each rung gets the Graph500 per-rung envelope: one four-hour wall shared by its
three phases (a backstop), a 4 GiB process peak (the largest single-process
resident high-water mark in a phase), a free-space admission with the declared
reserve, and a quiet-host launch check. The primary bound on a query is the
ladder spec's ``query_timeout_seconds``: the driver runs each variant in its own
process and kills it when one call has been in flight that long, so a runaway
query costs its variant's samples (``query_timeout``, ``not_run``) and not the
rung. A process that dies is ``query_crashed``. A refused query counts against
coverage. A query that fails at runtime, times out, crashes or returns a wrong
answer fails the rung with a typed cause, but every other variant still runs, so
every failure is recorded. The ladder stops at the first rung that does not
pass, and the card is rendered from the largest passing rung
(``gdc_scorecard_card``).

``run --diagnostic`` is for iterating on a rung: it skips the quiet-host wait
(``launch_host`` is ``{"skipped": "diagnostic"}``) and stamps every result
``claim: diagnostic_only``. A card is never built from such results, and a
certified climb never resumes over them (or the reverse).

``run --core-profile`` names the host core profile (``CORE_PROFILES``): how many
CPU cores BenchExec gives each phase. ``16-core`` is the default; ``8-core``
runs the same method on an 8-CPU host. Every result, card and summary records
its profile, and results of different profiles are never mixed: a climb does
not resume over another profile's results and a card refuses a ladder that mixes
them. A host with fewer available CPUs than the profile is refused
(``host_cores_insufficient``) before anything is written or launched.
"""

from __future__ import annotations

import argparse
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
import hashlib
from importlib.metadata import version
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from typing import Any
import uuid
import xml.etree.ElementTree as ET

from jsonschema import Draft202012Validator

from graphforge_bench import gdc_dataset_cache, phase_cgroup
from graphforge_bench import gdc_graphalytics_scorecard as graphalytics
from graphforge_bench.benchexec_authority import EvidenceError, Limits, normalize_run
from graphforge_bench.benchexec_process import (
    HUNG_EVIDENCE,
    HUNG_STATUS,
    wait_for_phase_trees_state,
)
from graphforge_bench.gdc_contracts import GdcContractError
from graphforge_bench.gdc_measurement_policy import (
    GdcMeasurementBoundaryError,
    assert_query_latency_authority,
)
from graphforge_bench.gdc_phase import TASK_SCHEMA, TELEMETRY_SCHEMA
from graphforge_bench.gdc_rung_inputs import (
    LadderSpec,
    RungInputError,
    check_reference,
    expected_counts,
    is_unpinned,
    load_ladder_spec,
    read_json,
    read_results,
    sha256_file,
    validate_schema,
)
from graphforge_bench.native_ladder_bundle import collect_inventory
from graphforge_bench.progressive_host_run import (
    DEFAULT_QUIET_HOST_WAIT_SECONDS,
    DEFAULT_RESERVE_BYTES,
    HOST_PROFILE_ID,
    MAXIMUM_WALL_SECONDS,
    SYSTEM_BENCHEXEC_PYTHON,
    HostRunError,
    _require_quiet_host,
    _wrap_executable_for_tmp,
    measure_host_capacity,
    producer_files,
    reclaim_workspace,
    require_work_root,
    resolve_host_benchexec_python,
)
from graphforge_bench.progressive_run import (
    ControllerError,
    _native_authority,
    _parse_benchexec_xml,
    _resolve_executable,
    _run_benchexec,
    _stage_benchmark_xml,
    publish_json_no_clobber,
    repository_commit,
)

RESULT_SCHEMA = "graphforge-gdc-rung-result/1"
PHASE_CGROUP_RECORD = ".phase-cgroup-paths.json"
DEFINITION = "graphforge-gdc-rung-phase-v1"
DRIVER_NAME = "graphforge-benchmark-gdc-scorecard"
LAUNCHER_NAME = "graphforge-gdc-phase"
PHASES = ("convert", "load", "query")
ENGINEERING_CLAIM = "engineering_evidence_only"
DIAGNOSTIC_CLAIM = "diagnostic_only"
DIAGNOSTIC_LAUNCH_HOST = {"skipped": "diagnostic"}
# The module that builds a declared workload (and reference) in a child process.
BUILDER_MODULES = {
    "snb-bi": "gdc_snb_scorecard",
    "snb-interactive": "gdc_snb_scorecard",
    "finbench-transaction": "gdc_finbench_transaction_scorecard",
}
# The one declaration of the rung's memory envelope (the result schema pins the same
# value): BenchExec's memory limit for every phase, and the second guard on a
# phase's largest single-process peak RSS.
MEMORY_LIMIT_BYTES = 4 * 1024**3


@dataclass(frozen=True)
class CoreProfile:
    """A host core profile: the CPU cores BenchExec gives every phase, and its definition.

    Only the core count differs between profiles; the memory limit, walls,
    timeouts, selections and references are the method's own. Results of
    different profiles measure different hardware and are never compared as
    like for like.
    """

    id: str
    cores: int
    definition: str


CORE_PROFILES = {
    profile.id: profile
    for profile in (
        CoreProfile("16-core", 16, DEFINITION),
        CoreProfile("8-core", 8, "graphforge-gdc-rung-phase-8-core-v1"),
    )
}
DEFAULT_CORE_PROFILE = CORE_PROFILES["16-core"]
SHARED_IDENTITY_KEYS = (
    "commit",
    "producer_sha256",
    "graphforge_version",
    "gf_sha256",
    "driver_sha256",
    "benchexec_python_sha256",
    "benchexec_version",
    "ladder_spec_sha256",
)


class LadderError(ValueError):
    """The ladder cannot launch or continue; nothing is recorded as a rung result."""

    def __init__(self, cause: str, message: str = "") -> None:
        super().__init__(f"{cause}: {message}" if message else cause)
        self.cause = cause


@dataclass(frozen=True)
class GdcExecutables:
    gf: Path
    driver: Path
    benchexec_python: Path


BenchExecRunner = Callable[[Path, GdcExecutables, Mapping[str, Any], Path], int]


def staged_definition(stage: Path) -> str:
    """The run definition of the staged ``benchmark.xml``: the one BenchExec runs."""
    try:
        names = [
            str(element.attrib.get("name"))
            for element in ET.parse(stage / "benchmark.xml").getroot().findall("rundefinition")
        ]
    except (OSError, ET.ParseError) as error:
        raise ControllerError(f"staged BenchExec definition is unreadable: {error}") from error
    known = {profile.definition for profile in CORE_PROFILES.values()}
    if len(names) != 1 or names[0] not in known:
        raise ControllerError(f"staged BenchExec definition is not a GDC rung phase: {names}")
    return names[0]


def host_benchexec(
    stage: Path, executables: GdcExecutables, identities: Mapping[str, Any], work_root: Path
) -> int:
    """The host's BenchExec, through the progressive host run's own launcher.

    Every phase runs under the rung's declared memory envelope as BenchExec's own
    memory limit (a cgroup `memory.max`), not the progressive ladder's 96 GB
    ceiling. GraphForge's bulk builder reads the cgroup it runs in, so it plans a
    build that fits the envelope. The run definition is the staged core profile's.
    """
    return _run_benchexec(
        stage,
        executables,
        identities,
        durable_root=work_root,
        home=work_root,
        rundefinition=staged_definition(stage),
        memory_limit=f"{MEMORY_LIMIT_BYTES}B",
    )


def available_cores() -> int:
    """The CPUs this process may run on: the set BenchExec allocates phase cores from."""
    return len(os.sched_getaffinity(0))


def require_host_cores(profile: CoreProfile, available: int) -> None:
    """Refuse a profile that needs more CPU cores than the host offers.

    BenchExec would refuse each phase at launch, after the rung had acquired its
    archive and staged its workspace; this refuses before anything is written.
    """
    if available < profile.cores:
        fitting = [other.id for other in CORE_PROFILES.values() if other.cores <= available]
        raise LadderError(
            "host_cores_insufficient",
            f"the {profile.id} profile needs {profile.cores} CPU cores and this host offers "
            f"{available}; profiles that fit: {', '.join(fitting) or 'none'}",
        )


def _digest(path: Path) -> str:
    return sha256_file(path)


def gdc_producer_digest(root: Path) -> str:
    """Bind the harness package, every core profile's phase definition and the GDC schemas."""
    paths = set(producer_files(root))
    paths.update(root / "definitions" / f"{p.definition}.xml" for p in CORE_PROFILES.values())
    paths.update((root / "schemas").glob("gdc-*.json"))
    paths.add(root / "schemas" / "benchexec-run-evidence.json")
    digest = hashlib.sha256()
    for path in sorted(paths):
        digest.update(path.relative_to(root).as_posix().encode() + b"\0")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def graphforge_version(gf: Path) -> str:
    completed = subprocess.run([str(gf), "--version"], capture_output=True, text=True, check=False)
    words = completed.stdout.split()
    if completed.returncode != 0 or len(words) != 2:
        raise LadderError("graphforge_version_unavailable", completed.stderr.strip())
    return words[1]


def ladder_identities(
    root: Path, spec: LadderSpec, executables: GdcExecutables, commit: str
) -> dict[str, Any]:
    return {
        "commit": commit,
        "producer_sha256": gdc_producer_digest(root),
        "graphforge_version": graphforge_version(executables.gf),
        "gf_sha256": _digest(executables.gf),
        "driver_sha256": _digest(executables.driver),
        "benchexec_python_sha256": _digest(executables.benchexec_python),
        "benchexec_version": version("BenchExec"),
        "ladder_spec_sha256": _digest(spec.path),
        "host_profile_id": HOST_PROFILE_ID,
    }


def _mount_type(path: Path) -> str:
    best, kind = "", "unknown"
    try:
        lines = Path("/proc/self/mounts").read_text(encoding="utf-8").splitlines()
    except OSError:
        return kind
    resolved = str(path.resolve())
    for line in lines:
        fields = line.split()
        if len(fields) < 3:
            continue
        point = fields[1].replace("\\040", " ")
        inside = resolved == point or resolved.startswith(point.rstrip("/") + "/")
        if inside and len(point) >= len(best):
            best, kind = point, fields[2]
    return kind


def _os_name() -> str:
    try:
        lines = Path("/etc/os-release").read_text(encoding="utf-8").splitlines()
    except OSError:
        return "unknown"
    values = dict(line.split("=", 1) for line in lines if "=" in line)
    name = values.get("NAME", "unknown").strip('"')
    release = values.get("VERSION_ID", "").strip('"')
    return f"{name} {release}".strip()


def _memory_bytes() -> int:
    for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
        if line.startswith("MemTotal:"):
            return int(line.split()[1]) * 1024
    raise LadderError("host_memory_unavailable")


def host_facts(work_root: Path, label: str, storage_medium: str) -> dict[str, Any]:
    """Measured host facts for the card's hardware line; label and medium are declared."""
    return {
        "label": label,
        "cores": os.cpu_count() or 0,
        "memory_bytes": _memory_bytes(),
        "storage_medium": storage_medium,
        "filesystem": _mount_type(work_root),
        "os": _os_name(),
    }


def uuid7() -> str:
    millis = int(time.time() * 1000)
    value = (millis << 80) | (0x7 << 76) | (secrets.randbits(12) << 64)
    value |= (0b10 << 62) | secrets.randbits(62)
    return str(uuid.UUID(int=value))


@dataclass
class Ladder:
    """Everything one ladder climb shares across its rungs."""

    root: Path
    spec: LadderSpec
    output_dir: Path
    work_root: Path
    cache_root: Path
    executables: GdcExecutables
    identities: Mapping[str, Any]
    host: Mapping[str, Any]
    opener: gdc_dataset_cache.Opener = gdc_dataset_cache.default_opener
    benchexec: BenchExecRunner = host_benchexec
    # A diagnostic climb skips the quiet-host wait and yields no card evidence.
    diagnostic: bool = False
    core_profile: CoreProfile = DEFAULT_CORE_PROFILE

    @property
    def claim(self) -> str:
        return DIAGNOSTIC_CLAIM if self.diagnostic else ENGINEERING_CLAIM


@dataclass
class PhaseRun:
    name: str
    failure: dict[str, Any] | None
    telemetry: Mapping[str, Any] | None = None
    benchexec: Mapping[str, Any] | None = None
    wall_seconds: float = 0.0


@dataclass
class Rung:
    """One rung attempt's accumulating record."""

    ladder: Ladder
    spec: Mapping[str, Any]
    failures: list[dict[str, Any]] = field(default_factory=list)
    documents: dict[str, str] = field(default_factory=dict)
    phases: dict[str, Any] = field(default_factory=dict)
    counts: dict[str, Any] | None = None
    references: dict[str, Path] = field(default_factory=dict)
    built: dict[str, Path] = field(default_factory=dict)
    phase_cgroups: list[Path] = field(default_factory=list)
    phase_tree_alive: bool = False
    phase_tree_unverified: bool = False

    @property
    def prefix(self) -> str:
        return f"{self.ladder.spec.suite_id}-{self.spec['id']}"

    @property
    def workspace_name(self) -> str:
        return f"gdc-{self.prefix}"

    @property
    def workspace(self) -> Path:
        return self.ladder.work_root / "workspace" / self.workspace_name

    def fail(self, phase: str, cause: str, detail: str) -> None:
        self.failures.append({"phase": phase, "cause": cause, "detail": detail[:2048]})

    def publish(self, suffix: str, document: Mapping[str, Any]) -> str:
        name = f"{self.prefix}-{suffix}.json"
        path = self.ladder.output_dir / name
        publish_json_no_clobber(path, document)
        self.documents[name] = _digest(path)
        return name


def _stage_phase(
    rung: Rung, parent: Path, task: dict[str, Any], wall_seconds: int
) -> tuple[Path, dict[str, Any]]:
    """Stage the definition, identity-checked executables and the phase task."""
    ladder = rung.ladder
    stage = Path(tempfile.mkdtemp(prefix="gf-gdc-phase-", dir=parent))
    _stage_benchmark_xml(
        ladder.root, stage, wall_seconds=wall_seconds, definition=ladder.core_profile.definition
    )
    bin_dir = stage / "bin"
    bin_dir.mkdir()
    tmp_dir = rung.workspace / "tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    staged: dict[str, str] = {}
    for name, source, key in (
        ("gf", ladder.executables.gf, "gf_sha256"),
        (DRIVER_NAME, ladder.executables.driver, "driver_sha256"),
    ):
        target = bin_dir / name
        try:
            # Same filesystem: a hard link stages the identical bytes without a copy.
            os.link(source, target)
        except OSError:
            shutil.copy2(source, target)
        target.chmod(target.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
        if _digest(target) != ladder.identities.get(key):
            raise ControllerError(f"staged executable identity mismatch: {name}")
        _wrap_executable_for_tmp(target, tmp_dir)
        staged[name] = str(target)
    harness = Path(__file__).resolve().parents[1]
    launcher = bin_dir / LAUNCHER_NAME
    progress_env = (
        f"export GF_GDC_PROGRESS_PATH={shlex.quote(str(stage / 'query-progress.jsonl'))}\n"
        if task.get("phase") == "query"
        else ""
    )
    launcher.write_text(
        "#!/bin/sh\n"
        f"export TMPDIR={shlex.quote(str(tmp_dir))}\n"
        + progress_env
        + f"export PYTHONPATH={shlex.quote(str(harness))}\n"
        + f'exec {shlex.quote(sys.executable)} -m graphforge_bench.gdc_phase "$@"\n',
        encoding="utf-8",
    )
    launcher.chmod(0o755)
    task = dict(task)
    for key in ("gf", "converter", "driver"):
        if key in task:
            task[key] = staged["gf" if key == "gf" else DRIVER_NAME]
    (stage / "phase.json").write_text(json.dumps(task, indent=2) + "\n", encoding="utf-8")
    stage.chmod(0o777)
    for path in stage.rglob("*"):
        if path.is_dir():
            path.chmod(0o777)
    return stage, task


def _phase_telemetry(raw: Path) -> Mapping[str, Any] | None:
    found: list[Mapping[str, Any]] = []
    for path in sorted(raw.rglob("*.log")):
        for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(value, Mapping) and value.get("schema") == TELEMETRY_SCHEMA:
                found.append(value)
    return found[0] if len(found) == 1 else None


def _in_flight_query(progress_file: Path) -> dict[str, str] | None:
    """Parse complete JSONL records and return the last unmatched start."""
    try:
        data = progress_file.read_bytes()
    except OSError:
        return None
    pending: dict[tuple[str, str, str], dict[str, str]] = {}
    for raw_line in data.splitlines(keepends=True):
        if not raw_line.endswith(b"\n"):
            continue
        try:
            value = json.loads(raw_line)
        except (json.JSONDecodeError, UnicodeDecodeError):
            continue
        if not isinstance(value, Mapping):
            continue
        action, query_id, binding_id, phase = (
            value.get("gdc_query"),
            value.get("query_id"),
            value.get("binding_id"),
            value.get("phase"),
        )
        if not all(isinstance(item, str) and item for item in (query_id, binding_id, phase)) or (
            phase != "warmup" and not re.fullmatch(r"run-[1-9][0-9]*", phase)
        ):
            continue
        key = (query_id, binding_id, phase)
        if action == "start" and set(value) == {"gdc_query", "query_id", "binding_id", "phase"}:
            pending[key] = {"query_id": query_id, "binding_id": binding_id, "phase": phase}
        elif (
            action == "end"
            and set(value) == {"gdc_query", "query_id", "binding_id", "phase", "latency_ns", "rows"}
            and isinstance(value.get("latency_ns"), int)
            and not isinstance(value.get("latency_ns"), bool)
            and isinstance(value.get("rows"), int)
            and not isinstance(value.get("rows"), bool)
        ):
            pending.pop(key, None)
    return next(reversed(pending.values()), None) if pending else None


def _run_columns(raw: Path) -> dict[str, str]:
    documents = sorted(raw.glob("*.xml"))
    if len(documents) != 1:
        raise ControllerError("exact BenchExec result XML is missing or ambiguous")
    runs = ET.parse(documents[0]).getroot().findall(".//run")
    if len(runs) != 1:
        raise ControllerError("BenchExec result must contain exactly one run")
    return {
        str(column.attrib.get("title")): str(column.attrib.get("value"))
        for column in runs[0]
        if column.attrib.get("value") is not None
    }


def benchexec_measurements(raw: Path, *, correctness: bool) -> dict[str, Any]:
    """BenchExec's run columns, including the exit value of a tool that failed."""
    measured = dict(_parse_benchexec_xml(raw, correctness=correctness))
    columns = _run_columns(raw)
    if (
        measured["exit_code"] is None
        and not measured["timed_out"]
        and measured["termination_reason"] in (None, "")
    ):
        if columns.get("exitsignal"):
            measured["signal"] = int(columns["exitsignal"])
        elif columns.get("returnvalue") is not None:
            measured["exit_code"] = int(columns["returnvalue"])
    return measured


def classify_phase(
    measured: Mapping[str, Any] | None,
    telemetry: Mapping[str, Any] | None,
    benchexec: Mapping[str, Any] | None,
    *,
    swapped: bool | None,
) -> tuple[str, str] | None:
    """The typed cause of a phase that did not pass, or None.

    A resource limit BenchExec enforced comes first, since it explains a missing
    or failed telemetry line; then the phase's own failure; then the 4 GiB
    process envelope; then the phase's own swap, which makes the measurement
    unusable (`swapped` is None when the phase's cgroup was never observed).
    """
    if measured is None:
        return "benchexec_failed", "BenchExec produced no result"
    if measured.get("timed_out") or measured.get("termination_reason") == "walltime":
        return "rung_wall_exceeded", "BenchExec stopped the phase at the rung wall"
    if measured.get("termination_reason") == "memory":
        peaks = [f"BenchExec memory {measured.get('peak_rss_bytes')}"]
        if telemetry is not None and telemetry.get("peak_rss_bytes"):
            peaks.append(f"process peak RSS {telemetry['peak_rss_bytes']}")
        return (
            "memory_limit_exceeded",
            f"BenchExec stopped the phase at its {MEMORY_LIMIT_BYTES} byte memory limit; "
            + ", ".join(peaks),
        )
    if measured.get("termination_reason") not in (None, ""):
        return "benchexec_failed", f"terminated: {measured.get('termination_reason')}"
    if telemetry is None:
        return "phase_telemetry_missing", "no graphforge-gdc-phase/1 line in the run log"
    failure = telemetry.get("failure")
    if isinstance(failure, Mapping):
        return str(failure.get("cause")), f"{failure.get('step')}: {failure.get('detail')}"
    peak = telemetry.get("peak_rss_bytes")
    if not isinstance(peak, int) or isinstance(peak, bool) or peak <= 0:
        return "phase_telemetry_missing", "the phase reports no process peak RSS"
    if peak > MEMORY_LIMIT_BYTES:
        return "memory_limit_exceeded", f"process peak RSS {peak} exceeds {MEMORY_LIMIT_BYTES}"
    if swapped is None:
        return (
            "phase_swap_unobserved",
            "the phase's cgroup was never read, so whether it swapped is unknown",
        )
    if swapped:
        return "phase_swapped", "the phase's own cgroup paged out"
    if benchexec is None or benchexec.get("outcome") != "passed":
        return "benchexec_failed", f"BenchExec outcome {benchexec and benchexec.get('outcome')}"
    return None


def _in_flight_detail(detail: str, in_flight: Mapping[str, str]) -> str:
    """Append a bounded query identity to failure detail."""
    suffix = (
        f"; in-flight {in_flight['query_id'][:500]}/"
        f"{in_flight['binding_id'][:500]} ({in_flight['phase'][:128]})"
    )
    return f"{detail[: max(0, 2048 - len(suffix))]}{suffix}"


def describe_failed_samples(evidence: Mapping[str, Any]) -> str:
    """Each distinct failed-sample error with its bindings, from the query evidence.

    The driver's own exit message only counts the failures and points at a
    workspace the teardown deletes; the per-sample error text is what diagnoses them.
    """
    grouped: dict[tuple[str, str, str], list[str]] = {}
    for variant in evidence.get("variants", []):
        for sample in variant.get("samples", []):
            if sample.get("status") == "failed":
                # A timed-out, crashed or skipped sample has no product error code:
                # its cause names it instead.
                key = (
                    str(variant.get("query_id")),
                    str(sample.get("error_code") or sample.get("cause")),
                    str(sample.get("error")),
                )
                grouped.setdefault(key, []).append(str(sample.get("binding_id")))
    parts = [
        f"{query_id} ({', '.join(bindings)}): {code}: {message}"
        for (query_id, code, message), bindings in grouped.items()
    ]
    return "; ".join(parts)[:2048]


def _hung_detail(raw: Path) -> str:
    """Why the supervisor killed BenchExec, from the evidence it left beside the raw output."""
    try:
        reason = json.loads((raw / HUNG_EVIDENCE).read_text(encoding="utf-8"))["reason"]
    except (OSError, ValueError, KeyError, TypeError):
        reason = "BenchExec did not exit"
    return f"{reason}; the process group was killed"


def run_phase(rung: Rung, name: str, task: dict[str, Any], wall_seconds: int) -> PhaseRun:
    ladder = rung.ladder
    parent = Path(tempfile.mkdtemp(prefix=".gf-gdc-authority-", dir=ladder.work_root))
    safe_to_remove = False
    try:
        stage, task = _stage_phase(
            rung, Path(parent), {"schema": TASK_SCHEMA, **task}, wall_seconds
        )
        rung.phase_tree_unverified = True
        record = rung.workspace / PHASE_CGROUP_RECORD
        record.write_text(
            json.dumps({"cgroup_paths": [], "verified": False}) + "\n", encoding="utf-8"
        )
        status = ladder.benchexec(stage, ladder.executables, ladder.identities, ladder.work_root)
        raw = stage / "raw"
        # The phase's own cgroup counters (#1914), not the host's: another process's
        # page-out on a shared host is not this phase's memory.
        swap = phase_cgroup.load_evidence(stage / phase_cgroup.EVIDENCE_NAME)
        phase_cgroups: list[Path] = []
        if swap is not None:
            path_map = swap.get("cgroup_paths", {})
            if isinstance(path_map, Mapping):
                phase_cgroups.extend(
                    Path(path) for path in path_map.values() if isinstance(path, str) and path
                )
            phase_cgroups.extend(
                Path(str(run["cgroup_path"]))
                for run in swap["runs"].values()
                if isinstance(run, Mapping)
                and isinstance(run.get("cgroup_path"), str)
                and run["cgroup_path"]
            )
        rung.phase_cgroups.extend(phase_cgroups)
        rung.phase_cgroups = list(dict.fromkeys(rung.phase_cgroups))
        record.write_text(
            json.dumps(
                {"cgroup_paths": [str(path) for path in rung.phase_cgroups], "verified": False}
            )
            + "\n",
            encoding="utf-8",
        )
        if not phase_cgroups:
            rung.fail(
                "teardown", "phase_tree_unverified", "phase cgroup path could not be observed"
            )
        else:
            tree_state = wait_for_phase_trees_state(rung.phase_cgroups)
            if tree_state == "empty":
                rung.phase_tree_unverified = False
                record.write_text(
                    json.dumps(
                        {
                            "cgroup_paths": [str(path) for path in rung.phase_cgroups],
                            "verified": True,
                        }
                    )
                    + "\n",
                    encoding="utf-8",
                )
                safe_to_remove = True
            elif tree_state == "alive":
                rung.phase_tree_alive = True
                rung.fail("teardown", "phase_tree_alive", "phase cgroup still contains processes")
            else:
                rung.fail(
                    "teardown", "phase_tree_unverified", "phase cgroup.events could not be read"
                )
        swapped = phase_cgroup.verdict(swap)
        if swap is not None and raw.is_dir():
            # Retain the counters beside the raw output (#1727), even when a known
            # phase failure stays the primary cause: they record the swapping.
            shutil.copyfile(stage / phase_cgroup.EVIDENCE_NAME, raw / phase_cgroup.EVIDENCE_NAME)
        telemetry = _phase_telemetry(raw) if raw.is_dir() else None
        measured: dict[str, Any] | None
        try:
            measured = benchexec_measurements(
                raw, correctness=telemetry is not None and telemetry.get("status") == "passed"
            )
        except (ControllerError, OSError, ValueError, ET.ParseError):
            measured = None
        document = None
        invalid: str | None = None
        if measured is not None and telemetry is not None:
            limits = Limits(
                float(wall_seconds),
                None,
                MEMORY_LIMIT_BYTES,
                tuple(range(ladder.core_profile.cores)),
            )
            try:
                document = normalize_run(benchexec=measured, graphforge=telemetry, limits=limits)
                validate_schema(ladder.root, "benchexec-run-evidence.json", document)
            except (EvidenceError, RungInputError) as error:
                document, invalid = None, str(error)
        cause = classify_phase(measured, telemetry, document, swapped=swapped)
        if cause is not None and cause[0] == "phase_swapped" and swap is not None:
            cause = (cause[0], phase_cgroup.detail(swap))
        if invalid is not None:
            cause = ("benchexec_evidence_invalid", invalid)
        elif status == HUNG_STATUS and (cause is None or cause[0] == "benchexec_failed"):
            # A phase's own failure stays primary; a hang explains a missing result.
            cause = ("benchexec_hung", _hung_detail(raw))
        elif cause is None and status != 0:
            cause = ("benchexec_failed", f"BenchExec exited {status}")
        in_flight = (
            _in_flight_query(stage / "query-progress.jsonl")
            if name == "query" and cause is not None
            else None
        )
        if in_flight is not None:
            result_schema = read_json(ladder.root / "schemas" / "gdc-rung-result.json")
            Draft202012Validator(result_schema["$defs"]["in_flight"]).validate(in_flight)
            cause = (cause[0], _in_flight_detail(cause[1], in_flight))
        if cause is not None and raw.is_dir():
            progress_file = stage / "query-progress.jsonl"
            if name == "query" and progress_file.is_file():
                shutil.copyfile(progress_file, raw / progress_file.name)
            shutil.copytree(raw, ladder.output_dir / f"{rung.prefix}-{name}-benchexec-raw")
    finally:
        if safe_to_remove:
            shutil.rmtree(parent)
    run = PhaseRun(
        name,
        None
        if cause is None
        else {
            "phase": name,
            "cause": cause[0],
            "detail": cause[1],
            **({"in_flight": in_flight} if name == "query" else {}),
        },
        telemetry,
        document,
        float(measured["wall_seconds"]) if measured is not None else 0.0,
    )
    phase: dict[str, Any] = {
        "outcome": document["outcome"] if document is not None else None,
        "wall_seconds": measured["wall_seconds"] if measured is not None else None,
        "cpu_seconds": measured["cpu_seconds"] if measured is not None else None,
        "peak_rss_bytes": telemetry.get("peak_rss_bytes") if telemetry is not None else None,
        "benchexec_document": None,
    }
    if document is not None:
        phase["benchexec_document"] = rung.publish(f"{name}-benchexec", document)
    rung.phases[name] = phase
    return run


def _acquire(rung: Rung) -> Path:
    ladder, spec = rung.ladder, rung.spec
    acquired = gdc_dataset_cache.acquire(
        suite_path=ladder.spec.suite_declaration,
        profile=str(ladder.spec.document["identity_profile"]),
        dataset_ids=[spec["dataset_id"]],
        cache_root=ladder.cache_root,
        work_root=ladder.work_root,
        root=ladder.spec.profile_root,
        repo_root=ladder.root.parent,
        opener=ladder.opener,
    )
    extracted = Path(acquired["extracted"][spec["dataset_id"]])
    rung.references = {key: Path(path) for key, path in acquired["extracted_references"].items()}
    subdir = spec.get("input_subdir")
    return extracted / subdir if subdir else extracted


def _reference_key(rung: Rung) -> str | None:
    """The pinned reference archive a built workload or reference reads, if any."""
    workload, reference = rung.spec["workload"], rung.spec["reference"]
    key = None
    if isinstance(workload, Mapping) and "short_reads" in workload:
        key = workload["short_reads"]["workload_key"]
    if isinstance(reference, Mapping) and "workload_key" in reference:
        key = reference["workload_key"]
    return None if key is None else f"{rung.spec['dataset_id']}:{key}"


def _build_inputs(rung: Rung, input_root: Path) -> bool:
    """Build a declared workload (and reference) from pinned LDBC inputs.

    The builder runs as a child process (``gdc_snb_scorecard``), so the
    Interactive snapshot index it holds is returned before any measured phase.
    The workload, reference and build notes are published as rung documents.
    """
    ladder, spec = rung.ladder, rung.spec
    workload = spec["workload"]
    try:
        parameters = gdc_dataset_cache.acquire(
            suite_path=ladder.spec.suite_declaration,
            profile=str(ladder.spec.document["identity_profile"]),
            dataset_ids=[workload["parameters"]["dataset_id"]],
            cache_root=ladder.cache_root,
            work_root=ladder.work_root,
            root=ladder.spec.profile_root,
            repo_root=ladder.root.parent,
            opener=ladder.opener,
        )
    except (gdc_dataset_cache.DatasetCacheError, GdcContractError) as error:
        rung.fail("inputs", error.cause, str(error))
        return False
    key = _reference_key(rung)
    reference_root = rung.references.get(key) if key is not None else None
    if key is not None and reference_root is None:
        rung.fail("inputs", "reference_missing", f"no pinned reference {key}")
        return False
    directory = rung.workspace / "inputs"
    directory.mkdir()
    request = {
        "workload": workload,
        "reference": spec["reference"],
        "profile_root": str(ladder.spec.profile_root.resolve()),
        "input_root": str(input_root.resolve()),
        "parameters_root": str(
            Path(parameters["extracted"][workload["parameters"]["dataset_id"]]).resolve()
        ),
        "reference_root": str(reference_root.resolve()) if reference_root else None,
        "suite_id": ladder.spec.suite_id,
        "rung_id": spec["id"],
        "mapping": str(_mapping_path(ladder.spec, spec["id"]).resolve()),
    }
    (directory / "request.json").write_text(json.dumps(request, indent=2), encoding="utf-8")
    harness = Path(__file__).resolve().parents[1]
    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            f"graphforge_bench.{BUILDER_MODULES[workload['builder']]}",
            "--request",
            str(directory / "request.json"),
            "--output-dir",
            str(directory),
        ],
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, "PYTHONPATH": str(harness)},
    )
    if completed.returncode != 0:
        try:
            error = json.loads(completed.stderr.strip().splitlines()[-1])
            cause, message = str(error["cause"]), str(error["message"])
        except (IndexError, KeyError, TypeError, json.JSONDecodeError):
            cause, message = "inputs_build_failed", completed.stderr.strip()[-2048:]
        rung.fail("inputs", cause, message)
        return False
    for name in ("workload", "reference", "notes"):
        path = directory / f"{name}.json"
        if path.is_file():
            document = read_json(path)
            if name == "reference":
                try:
                    validate_schema(ladder.root, "gdc-rung-reference.json", document)
                except RungInputError as invalid:
                    rung.fail("inputs", invalid.cause, str(invalid))
                    return False
            rung.built[name] = ladder.output_dir / rung.publish(f"inputs-{name}", document)
    if "workload" not in rung.built:
        rung.fail("inputs", "inputs_build_failed", "the builder wrote no workload")
        return False
    return True


def _workload_path(rung: Rung) -> Path:
    built = rung.built.get("workload")
    return built if built is not None else rung.ladder.spec.resolve(rung.spec["workload"])


def _execute(rung: Rung) -> None:
    """Acquire, convert, load, query and check; record failures, never raise them."""
    ladder, spec = rung.ladder, rung.spec
    try:
        input_root = _acquire(rung)
    except (gdc_dataset_cache.DatasetCacheError, GdcContractError) as error:
        rung.fail("acquisition", error.cause, str(error))
        return
    if ladder.spec.document["metric_shape"] == "graphalytics":
        try:
            # The archive's .properties must agree with the committed ladder and
            # workload (counts, direction, algorithms, source vertices).
            graphalytics.check_archive(ladder.spec, spec, input_root)
        except RungInputError as error:
            rung.fail("acquisition", error.cause, str(error))
            return
    workspace = rung.workspace
    workspace.mkdir(parents=True)
    if isinstance(spec["workload"], Mapping) and not _build_inputs(rung, input_root):
        return
    remaining = MAXIMUM_WALL_SECONDS

    def phase(name: str, task: dict[str, Any]) -> PhaseRun | None:
        nonlocal remaining
        if remaining < 1:
            rung.fail(name, "rung_wall_exceeded", "the rung's four-hour wall is spent")
            return None
        run = run_phase(rung, name, task, int(remaining))
        remaining -= int(run.wall_seconds + 0.999_999)
        if run.failure is not None:
            rung.failures.append(run.failure)
        return run

    converted = workspace / "converted"
    convert = phase(
        "convert",
        {
            "phase": "convert",
            "converter": DRIVER_NAME,
            "mapping": str(_mapping_path(ladder.spec, spec["id"]).resolve()),
            "input_root": str(input_root.resolve()),
            "output_dir": str(converted),
        },
    )
    if convert is None or convert.failure is not None:
        return
    try:
        manifest = read_json(converted / "conversion-manifest.json")
        counts = expected_counts(ladder.spec, spec["id"], manifest)
    except RungInputError as error:
        rung.fail("counts", error.cause, str(error))
        return
    rung.counts = {
        "published": counts.published,
        "published_snapshot": counts.published_snapshot,
        "discrepancies": counts.discrepancies,
    }
    expected_name = rung.publish("expected-counts", counts.expected)
    project = workspace / "project"
    load = phase(
        "load",
        {
            "phase": "load",
            "gf": "gf",
            "project": str(project),
            "converted": str(converted),
            "operation_uuid": uuid7(),
        },
    )
    if load is None or load.failure is not None:
        return
    reference = spec["reference"]
    results_dir = workspace / "results"
    if reference is not None:
        results_dir.mkdir()
    evidence_path = workspace / "query-evidence.json"
    query = phase(
        "query",
        {
            "phase": "query",
            "gf": "gf",
            "driver": DRIVER_NAME,
            "project": str(project),
            "workload": str(_workload_path(rung).resolve()),
            "expected_counts": str((ladder.output_dir / expected_name).resolve()),
            "evidence": str(evidence_path),
            "results_dir": str(results_dir) if reference is not None else None,
            "query_timeout_seconds": ladder.spec.document["query_timeout_seconds"],
        },
    )
    # A query that failed at runtime still wrote evidence for every binding;
    # check it so every wrong answer is recorded too. Any other query-phase
    # failure (a refused reconciliation, a resource limit) leaves nothing to check.
    if query is None or (query.failure is not None and query.failure["cause"] != "query_failed"):
        return
    try:
        evidence = read_json(evidence_path)
    except RungInputError as error:
        rung.fail("query", "query_evidence_missing", str(error))
        return
    rung.publish("query-evidence", evidence)
    if query.failure is not None and (described := describe_failed_samples(evidence)):
        query.failure["detail"] = described
    try:
        assert_query_latency_authority(evidence)
    except GdcMeasurementBoundaryError as error:
        rung.fail("query", "latency_authority_refused", f"{error.cause}: {error}")
        return
    _check(rung, evidence, results_dir, input_root)


def _mapping_path(spec: LadderSpec, rung_id: str) -> Path:
    ladder = spec.counts_ladder()
    if "datasets" in ladder:
        entry = next(item for item in ladder["datasets"] if item["id"] == rung_id)
        return spec.resolve(entry["load_mapping"])
    return spec.resolve(ladder["load_mapping"])


def _check(rung: Rung, evidence: Mapping[str, Any], results_dir: Path, input_root: Path) -> None:
    reference_spec = rung.spec["reference"]
    reference = None
    reference_sha256 = None
    try:
        if reference_spec is not None and "archive_outputs" in reference_spec:
            # Millions of rows at the real rungs: built by code from the
            # archive's reference outputs, not schema-validated row by row.
            reference, reference_sha256 = graphalytics.archive_reference(
                rung.ladder.spec, rung.spec, input_root
            )
        elif reference_spec is not None:
            if "builder" in reference_spec:
                built = rung.built.get("reference")
                if built is None:
                    raise RungInputError("reference_missing", "the builder wrote no reference")
                path = built
            elif "cache_path" in reference_spec:
                # A reference too large for the repository lives in the dataset
                # cache; the spec pins its bytes.
                path = rung.ladder.cache_root / reference_spec["cache_path"]
                if not path.is_file():
                    raise RungInputError("reference_missing", f"no reference at {path}")
                if sha256_file(path) != reference_spec["sha256"]:
                    raise RungInputError(
                        "reference_digest_mismatch",
                        f"{path} is not the reference the rung spec pins",
                    )
            else:
                path = rung.ladder.spec.resolve(reference_spec["path"])
            reference = read_json(path)
            validate_schema(rung.ladder.root, "gdc-rung-reference.json", reference)
            if (reference["suite_id"], reference["rung_id"]) != (
                rung.ladder.spec.suite_id,
                rung.spec["id"],
            ):
                raise RungInputError("invalid_rung_spec", "the reference belongs to another rung")
            reference_sha256 = sha256_file(path)
        results = read_results(results_dir) if reference is not None else {}
    except RungInputError as error:
        rung.fail("check", error.cause, str(error))
        return
    try:
        correctness = check_reference(
            reference=reference,
            reference_sha256=reference_sha256,
            evidence=evidence,
            results=results,
            # A pinned cache reference is the suite's whole answer key.
            complete=reference_spec is not None and "cache_path" in reference_spec,
        )
    except RungInputError as error:
        # A result file is read as the check consumes it, so a malformed one surfaces here.
        rung.fail("check", error.cause, str(error))
        return
    rung.publish("correctness", correctness)
    for mismatch in correctness["mismatches"]:
        if mismatch["cause"] != "query_failed":  # already the query phase's failure
            rung.fail(
                "check",
                mismatch["cause"],
                f"{mismatch['query_id']}/{mismatch['binding_id']}: {mismatch['detail']}",
            )
    if reference is not None and correctness["checked"] == 0:
        rung.fail("check", "reference_not_applied", "no measured result has a reference entry")


def _teardown(rung: Rung) -> dict[str, Any]:
    ladder = rung.ladder
    tree_state = wait_for_phase_trees_state(rung.phase_cgroups)
    if rung.phase_tree_alive or rung.phase_tree_unverified or tree_state != "empty":
        if rung.phase_tree_unverified:
            if not any(failure["cause"] == "phase_tree_unverified" for failure in rung.failures):
                rung.fail(
                    "teardown", "phase_tree_unverified", "phase cgroup path could not be observed"
                )
        elif rung.phase_tree_alive or tree_state == "alive":
            rung.fail("teardown", "phase_tree_alive", "phase cgroup still contains processes")
        else:
            rung.fail("teardown", "phase_tree_unverified", "phase cgroup.events could not be read")
    else:
        reclaim_workspace(ladder.work_root, rung.workspace_name)
    inventory = collect_inventory(ladder.work_root, None)
    rung.publish("inventory", inventory)
    if not inventory["empty"]:
        rung.fail("teardown", "teardown_incomplete", ", ".join(inventory["entries"])[:2048])
    return {"empty": inventory["empty"], "entries": inventory["entries"]}


def _result(
    rung: Rung,
    status: str,
    *,
    launch_host: Mapping[str, Any] | None,
    capacity: Mapping[str, Any] | None,
    inventory: Mapping[str, Any] | None,
) -> dict[str, Any]:
    return {
        "schema": RESULT_SCHEMA,
        "suite_id": rung.ladder.spec.suite_id,
        "rung_id": rung.spec["id"],
        "label": rung.spec["label"],
        "core_profile": rung.ladder.core_profile.id,
        "status": status,
        "failure": rung.failures[0] if rung.failures else None,
        "failures": rung.failures,
        "identities": dict(rung.ladder.identities),
        "limits": {
            "wall_seconds": MAXIMUM_WALL_SECONDS,
            "query_timeout_seconds": rung.ladder.spec.document["query_timeout_seconds"],
            "memory_bytes": MEMORY_LIMIT_BYTES,
            "cores": rung.ladder.core_profile.cores,
        },
        "launch_host": dict(launch_host) if launch_host is not None else None,
        "work_root_capacity": dict(capacity) if capacity is not None else None,
        "host": dict(rung.ladder.host),
        "phases": rung.phases,
        "counts": rung.counts,
        "documents": rung.documents,
        "inventory": inventory,
        "claim": rung.ladder.claim,
        "certification": False,
    }


def _publish_result(rung: Rung, result: dict[str, Any]) -> dict[str, Any]:
    validate_schema(rung.ladder.root, "gdc-rung-result.json", result)
    publish_json_no_clobber(rung.ladder.output_dir / f"{rung.prefix}-result.json", result)
    return result


def run_rung(
    ladder: Ladder,
    rung_spec: Mapping[str, Any],
    *,
    launch_host: Mapping[str, Any] | None,
    capacity: Mapping[str, Any],
) -> dict[str, Any]:
    """Run one admitted rung to a published result; teardown always runs."""
    rung = Rung(ladder, rung_spec)
    if rung.workspace.is_symlink():
        raise LadderError("workspace_link_refused", str(rung.workspace))
    if rung.workspace.exists():
        record = rung.workspace / PHASE_CGROUP_RECORD
        try:
            paths = json.loads(record.read_text(encoding="utf-8"))["cgroup_paths"]
            if (
                not isinstance(paths, list)
                or not paths
                or not all(isinstance(path, str) and path for path in paths)
            ):
                raise ValueError("missing cgroup paths")
            rung.phase_cgroups = [Path(path) for path in paths]
            state = wait_for_phase_trees_state(rung.phase_cgroups)
        except (OSError, ValueError, KeyError, TypeError):
            state = "unverified"
        if state != "empty":
            cause = "phase_tree_alive" if state == "alive" else "phase_tree_unverified"
            detail = (
                "phase cgroup still contains processes"
                if state == "alive"
                else "existing workspace has no verifiable phase cgroup paths"
            )
            rung.fail("teardown", cause, detail)
            rung.phase_tree_alive = state == "alive"
            rung.phase_tree_unverified = state == "unverified"
            inventory = collect_inventory(ladder.work_root, None)
            rung.publish("inventory", inventory)
            result = _result(
                rung,
                "failed",
                launch_host=launch_host,
                capacity=capacity,
                inventory=inventory,
            )
            return _publish_result(rung, result)
        reclaim_workspace(ladder.work_root, rung.workspace_name)
    try:
        _execute(rung)
    except BaseException as error:
        if rung.phase_tree_unverified:
            rung.fail(
                "teardown",
                "phase_tree_unverified",
                f"phase ended before its cgroup tree was verified: {type(error).__name__}: {error}",
            )
        else:
            rung.fail("harness", "phase_execution_interrupted", f"{type(error).__name__}: {error}")
    inventory = _teardown(rung)
    status = "failed" if rung.failures else "passed"
    result = _result(rung, status, launch_host=launch_host, capacity=capacity, inventory=inventory)
    return _publish_result(rung, result)


def not_admitted(
    ladder: Ladder,
    rung_spec: Mapping[str, Any],
    *,
    launch_host: Mapping[str, Any] | None,
    cause: str,
) -> dict[str, Any]:
    rung = Rung(ladder, rung_spec)
    rung.fail("admission", cause, "the work root's free space is at or below the reserve")
    inventory = _teardown(rung)
    result = _result(
        rung, "not_admitted", launch_host=launch_host, capacity=None, inventory=inventory
    )
    return _publish_result(rung, result)


NOT_PINNED = "rung_not_pinned"


def not_pinned(ladder: Ladder, rung_spec: Mapping[str, Any]) -> dict[str, Any]:
    """Record a declared rung whose dataset is not pinned; nothing is launched."""
    rung = Rung(ladder, rung_spec)
    rung.fail("admission", NOT_PINNED, str(rung_spec["not_pinned"]))
    inventory = _teardown(rung)
    result = _result(rung, "not_admitted", launch_host=None, capacity=None, inventory=inventory)
    return _publish_result(rung, result)


def skipped_unpinned(result: Mapping[str, Any]) -> bool:
    return result["status"] == "not_admitted" and result["failure"]["cause"] == NOT_PINNED


def _existing_result(ladder: Ladder, rung_spec: Mapping[str, Any]) -> dict[str, Any] | None:
    prefix = f"{ladder.spec.suite_id}-{rung_spec['id']}"
    path = ladder.output_dir / f"{prefix}-result.json"
    if not path.exists():
        if any(ladder.output_dir.glob(f"{prefix}-*")):
            raise LadderError("existing_attempt_requires_inspection", prefix)
        return None
    result = read_json(path)
    validate_schema(ladder.root, "gdc-rung-result.json", result)
    recorded = {key: result["identities"].get(key) for key in SHARED_IDENTITY_KEYS}
    current = {key: ladder.identities.get(key) for key in SHARED_IDENTITY_KEYS}
    if recorded != current:
        raise LadderError("ladder_identity_mismatch", prefix)
    if result["claim"] != ladder.claim:
        # Diagnostic results never seed a certified climb, nor the reverse.
        raise LadderError("ladder_claim_mismatch", prefix)
    if result["core_profile"] != ladder.core_profile.id:
        # Another profile measured other hardware: never resumed over (#2416).
        raise LadderError(
            "ladder_core_profile_mismatch",
            f"{prefix} ran under {result['core_profile']}, this climb is {ladder.core_profile.id}",
        )
    return result


def climb(
    ladder: Ladder,
    *,
    reserved_headroom_bytes: int,
    quiet_host_wait_seconds: int,
    through: str | None = None,
    quiet_host: Callable[[int], Mapping[str, Any]] = _require_quiet_host,
) -> list[dict[str, Any]]:
    """Advance the ladder, resuming after its passed prefix; stop at the first non-pass."""
    rungs = list(ladder.spec.document["rungs"])
    if through is not None:
        ids = [rung["id"] for rung in rungs]
        if through not in ids:
            raise LadderError("unknown_rung", through)
        rungs = rungs[: ids.index(through) + 1]
    results: list[dict[str, Any]] = []
    for position, rung_spec in enumerate(rungs):
        result = _existing_result(ladder, rung_spec)
        if result is None and is_unpinned(rung_spec):
            result = not_pinned(ladder, rung_spec)
        if result is not None and skipped_unpinned(result):
            results.append(result)
            # #952 decision 2026-10-08: an unpinned rung is recorded and the
            # climb continues to the next pinned rung; with none left it ends.
            if any(not is_unpinned(later) for later in rungs[position + 1 :]):
                continue
            break
        if result is None:
            try:
                launch_host = (
                    DIAGNOSTIC_LAUNCH_HOST
                    if ladder.diagnostic
                    else quiet_host(quiet_host_wait_seconds)
                )
            except HostRunError as error:
                # Not a rung outcome: nothing launched, so nothing is recorded.
                raise LadderError("host_not_quiet", str(error)) from error
            try:
                capacity = measure_host_capacity(ladder.work_root, reserved_headroom_bytes)
            except HostRunError as error:
                results.append(
                    not_admitted(ladder, rung_spec, launch_host=launch_host, cause=str(error))
                )
                break
            result = run_rung(ladder, rung_spec, launch_host=launch_host, capacity=capacity)
        results.append(result)
        if result["status"] != "passed":
            break
    return results


def ladder_finished(spec: LadderSpec, results: Sequence[Mapping[str, Any]]) -> bool:
    """A ladder is finished once a rung did not pass or every rung passed."""
    if results and results[-1]["status"] != "passed":
        return True
    return len(results) == len(spec.document["rungs"])


def prepare(
    *,
    root: Path,
    ladder_path: Path,
    output_dir: Path,
    work_root: Path,
    cache_root: Path,
    executables: GdcExecutables,
    commit: str,
    host_label: str,
    storage_medium: str,
    opener: gdc_dataset_cache.Opener = gdc_dataset_cache.default_opener,
    benchexec: BenchExecRunner = host_benchexec,
    diagnostic: bool = False,
    core_profile: CoreProfile = DEFAULT_CORE_PROFILE,
) -> Ladder:
    work_root = require_work_root(work_root)
    output_dir.mkdir(parents=True, exist_ok=True)
    output = output_dir.resolve()
    if output == work_root or output.is_relative_to(work_root):
        raise LadderError("output_dir_inside_work_root", str(output))
    spec = load_ladder_spec(root, ladder_path)
    return Ladder(
        root=root,
        spec=spec,
        output_dir=output,
        work_root=work_root,
        cache_root=cache_root,
        executables=executables,
        identities=ladder_identities(root, spec, executables, commit),
        host=host_facts(work_root, host_label, storage_medium),
        opener=opener,
        benchexec=benchexec,
        diagnostic=diagnostic,
        core_profile=core_profile,
    )


def main(argv: Sequence[str] | None = None) -> int:
    from graphforge_bench import gdc_scorecard_card as card

    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="climb a suite's ladder, then render its card")
    render = commands.add_parser("render", help="render the card of a finished ladder")
    inventory = commands.add_parser("inventory", help="inventory the work root")
    for command in (run, render):
        command.add_argument("--ladder", type=Path, required=True)
        command.add_argument("--output-dir", type=Path, required=True)
    for command in (run, inventory):
        command.add_argument("--work-root", type=Path, required=True)
    run.add_argument("--dataset-cache", type=Path, required=True)
    run.add_argument("--gf", required=True)
    run.add_argument("--driver", required=True)
    run.add_argument("--benchexec-python", default=str(SYSTEM_BENCHEXEC_PYTHON))
    run.add_argument("--reserved-headroom-bytes", type=int, default=DEFAULT_RESERVE_BYTES)
    run.add_argument("--quiet-host-wait-seconds", type=int, default=DEFAULT_QUIET_HOST_WAIT_SECONDS)
    run.add_argument("--through", help="stop after this rung id, leaving the ladder open")
    run.add_argument(
        "--diagnostic",
        action="store_true",
        help="skip the quiet-host wait; results are diagnostic_only and never card evidence",
    )
    run.add_argument(
        "--core-profile",
        choices=sorted(CORE_PROFILES),
        default=DEFAULT_CORE_PROFILE.id,
        help="CPU cores BenchExec gives each phase; results of different profiles never mix",
    )
    run.add_argument("--host-label", default="OVHC-AGENCY")
    run.add_argument("--storage-medium", default="NVMe")
    args = parser.parse_args(argv)
    root = Path(__file__).resolve().parents[2]
    try:
        if args.command == "inventory":
            document = collect_inventory(require_work_root(args.work_root), None)
            print(json.dumps(document, sort_keys=True))
            return 0 if document["empty"] else 2
        if args.command == "render":
            spec = load_ladder_spec(root, args.ladder)
            paths = card.write_card(root, spec, args.output_dir.resolve())
            print(paths["text"].read_text(encoding="utf-8"), end="")
            return 0
        core_profile = CORE_PROFILES[args.core_profile]
        # Before anything is resolved, written or launched: a host short of the
        # profile's cores is refused here, not by BenchExec mid-rung.
        require_host_cores(core_profile, available_cores())
        executables = GdcExecutables(
            gf=_resolve_executable(args.gf, "gf"),
            driver=_resolve_executable(args.driver, DRIVER_NAME),
            benchexec_python=resolve_host_benchexec_python(Path(args.benchexec_python)),
        )
        ladder = prepare(
            root=root,
            ladder_path=args.ladder,
            output_dir=args.output_dir,
            work_root=args.work_root,
            cache_root=args.dataset_cache,
            executables=executables,
            commit=repository_commit(root),
            host_label=args.host_label,
            storage_medium=args.storage_medium,
            diagnostic=args.diagnostic,
            core_profile=core_profile,
        )
        try:
            # The same native BenchExec admission the Graph500 host ladder requires.
            _native_authority()
        except (ControllerError, OSError) as error:
            raise LadderError("native_authority_unavailable", str(error)) from error
        results = climb(
            ladder,
            reserved_headroom_bytes=args.reserved_headroom_bytes,
            quiet_host_wait_seconds=args.quiet_host_wait_seconds,
            through=args.through,
        )
        summary: dict[str, Any] = {
            "suite_id": ladder.spec.suite_id,
            "core_profile": ladder.core_profile.id,
            "rungs": [
                {"rung_id": r["rung_id"], "status": r["status"], "failure": r["failure"]}
                for r in results
            ],
            "finished": ladder_finished(ladder.spec, results),
        }
        # A ladder ends at its first typed failure by design; that is a
        # result, published on the card. Only a card that cannot be built
        # (no passing rung) or a refused launch is an error.
        if ladder.diagnostic:
            summary["diagnostic"] = True
        elif summary["finished"]:
            summary["card"] = str(card.write_card(root, ladder.spec, ladder.output_dir)["text"])
        print(json.dumps(summary, sort_keys=True))
        return 0
    except (LadderError, RungInputError, card.CardError) as error:
        print(json.dumps({"error": {"cause": error.cause, "message": str(error)}}), file=sys.stderr)
        return 2
    except (ControllerError, OSError) as error:
        print(
            json.dumps({"error": {"cause": "execution_failed", "message": str(error)}}),
            file=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
