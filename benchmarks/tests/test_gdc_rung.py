"""Drive a tiny GDC scorecard ladder end to end, then check its card.

The committed rung fixture (``fixtures/gdc/rung-fixture``) has three rungs in
the SNB Interactive v1 CSV shape: sf0 passes, sf1 fails typed (one query fails
at runtime and one reference answer is wrong), and sf2 is never attempted. The
real converter, ``gf`` and query driver run every phase. Only BenchExec is
replaced: CI runners cannot delegate cgroups, so ``FakeBenchExec`` runs the
tool-info module's own command line as a child process and writes BenchExec's
result XML and log layout with that child's measured wall and CPU time.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
from pathlib import Path
import resource
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
from typing import Any
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

from graphforge_bench import gdc_rung, phase_cgroup
from graphforge_bench.benchexec_process import HUNG_EVIDENCE, HUNG_STATUS
from graphforge_bench.gdc_contracts import workspace_root
from graphforge_bench.gdc_measurement_policy import (
    CARD_METRIC_SOURCES,
    GdcMeasurementBoundaryError,
)
from graphforge_bench.gdc_rung_inputs import (
    RungInputError,
    check_reference,
    expected_counts,
    load_ladder_spec,
    matches,
    read_results,
    result_digest,
)
from graphforge_bench.gdc_scorecard_card import (
    MAKESPAN_NOT_MEASURED,
    CardError,
    render_card,
    write_card,
)
from graphforge_bench.progressive_host_run import (
    HostRunError,
    reclaim_rung_workspace,
    reclaim_workspace,
)
from graphforge_bench.progressive_run import (
    ControllerError,
    _run_benchexec,
    _stage_benchmark_xml,
)
from graphforge_bench.tools.graphforge_gdc_phase import EXECUTABLE, Tool
from jsonschema import Draft202012Validator

from tests.test_gdc_scorecard_load import converter_binary, gf_binary

ROOT = workspace_root()
FIXTURE = ROOT / "fixtures" / "gdc" / "rung-fixture"
LADDER = FIXTURE / "ladder-spec.json"
COMMIT = "f013587f0123456789abcdef0123456789abcdef"
QUIET = {"window_seconds": 60, "waited_seconds": 0, "mean_busy_cores": 0.1, "peak_busy_cores": 0.4}
CARD_LABELS = (
    "Hardware",
    "Graph",
    "Load time",
    "On disk",
    "Coverage",
    "Throughput",
    "Latency",
    "Peak RAM",
    "Correctness",
    "Next rung",
)


def serve_fixture_archives(url: str) -> contextlib.AbstractContextManager[io.BytesIO]:
    """The dataset cache's opener, serving the committed archives with no network."""
    name = url.rsplit("/", 1)[1]
    return contextlib.closing(io.BytesIO((FIXTURE / "archives" / name).read_bytes()))


# BenchExec's run status for a run it stopped at a limit.
TERMINATED_STATUS = {"walltime": "TIMEOUT", "memory": "OUT OF MEMORY"}


class FakeBenchExec:
    """Runs a staged phase the way BenchExec would, writing BenchExec's output layout."""

    def __init__(self, *, termination: str | None = None, swap: str | None = "clean") -> None:
        self.termination = termination
        # What the run's cgroup sampler saw: "clean" (observed, no swap), "swapped",
        # or None (the phase's cgroup was never observed).
        self.swap = swap
        self.stages: list[Path] = []
        # The run definition and its cpuCores, as each staged benchmark.xml declares them.
        self.definitions: list[tuple[str, str]] = []

    def __call__(self, stage: Path, executables: Any, identities: Any, work_root: Path) -> int:
        self.stages.append(stage)
        benchmark = ET.parse(stage / "benchmark.xml").getroot()
        self.definitions.append(
            (gdc_rung.staged_definition(stage), str(benchmark.attrib.get("cpuCores")))
        )
        raw = stage / "raw"
        raw.mkdir()
        task = SimpleNamespace(input_files_or_identifier=[str(stage / "phase.json")])
        argv = Tool().cmdline(str(stage / "bin" / EXECUTABLE), [], task, {})
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        started = time.monotonic()
        completed = subprocess.run(
            argv,
            capture_output=True,
            text=True,
            check=False,
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(work_root)},
        )
        wall = time.monotonic() - started
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        cpu = (after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime)
        logs = raw / f"benchmark.{gdc_rung.DEFINITION}.logfiles"
        logs.mkdir()
        (logs / "phase.json.log").write_text(
            " ".join(argv) + "\n\n" + "-" * 80 + "\n\n" + completed.stdout + completed.stderr,
            encoding="utf-8",
        )
        status = "DONE" if completed.returncode == 0 else "ERROR"
        columns = {
            "status": status if self.termination is None else TERMINATED_STATUS[self.termination],
            "walltime": f"{wall:.6f}s",
            "cputime": f"{cpu:.6f}s",
            "memory": f"{after.ru_maxrss * 1024}B",
            "blkio-read": "0B",
            "blkio-write": "0B",
            "pressure-cpu-some": "0s",
            "pressure-io-some": "0s",
            "pressure-memory-some": "0s",
            "returnvalue": str(completed.returncode),
        }
        if self.termination is not None:
            columns["terminationreason"] = self.termination
        result = ET.Element("result")
        run = ET.SubElement(result, "run", name="phase.json")
        for title, value in columns.items():
            ET.SubElement(run, "column", title=title, value=value)
        ET.ElementTree(result).write(raw / f"benchmark.results.{gdc_rung.DEFINITION}.xml")
        if self.swap is not None:
            pages = 7 if self.swap == "swapped" else 0
            fake_cgroup = work_root.parent / "fake-cgroups" / stage.name
            fake_cgroup.parent.mkdir(exist_ok=True)
            fake_cgroup.mkdir()
            (fake_cgroup / "cgroup.procs").write_text("", encoding="ascii")
            (fake_cgroup / "cgroup.events").write_text("populated 0\n", encoding="ascii")
            (stage / phase_cgroup.EVIDENCE_NAME).write_text(
                json.dumps(
                    {
                        "schema": phase_cgroup.SCHEMA,
                        "samples": 3,
                        "runs": {
                            "benchmark_fake": {
                                "pswpout_pages": pages,
                                "swap_peak_bytes": pages * 4096,
                                "swap_max": "0",
                                "cgroup_path": str(fake_cgroup),
                            }
                        },
                    }
                ),
                encoding="utf-8",
            )
        return 0


def digest_of(path: Path) -> str:
    import hashlib

    return hashlib.sha256(path.read_bytes()).hexdigest()


class Scratch(unittest.TestCase):
    def setUp(self) -> None:
        scratch = tempfile.TemporaryDirectory(prefix="gdc-rung-")
        self.addCleanup(scratch.cleanup)
        self.scratch = Path(scratch.name)
        self.work = self.scratch / "work"
        self.work.mkdir()
        self.output = self.scratch / "evidence"
        self.cache = self.scratch / "cache"

    def ladder(
        self,
        executables: gdc_rung.GdcExecutables,
        benchexec: Any,
        *,
        opener: Any = serve_fixture_archives,
        diagnostic: bool = False,
        core_profile: gdc_rung.CoreProfile = gdc_rung.DEFAULT_CORE_PROFILE,
    ) -> gdc_rung.Ladder:
        return gdc_rung.prepare(
            root=ROOT,
            ladder_path=LADDER,
            output_dir=self.output,
            work_root=self.work,
            cache_root=self.cache,
            executables=executables,
            commit=COMMIT,
            host_label="CI-RUNNER",
            storage_medium="SSD",
            opener=opener,
            benchexec=benchexec,
            diagnostic=diagnostic,
            core_profile=core_profile,
        )


class TinyLadderEndToEndTests(Scratch):
    @classmethod
    def setUpClass(cls) -> None:
        cls.executables = gdc_rung.GdcExecutables(
            gf=gf_binary(), driver=converter_binary(), benchexec_python=Path(sys.executable)
        )

    def test_tiny_ladder_stops_at_the_first_typed_failure_and_renders_its_card(self) -> None:
        benchexec = FakeBenchExec()
        ladder = self.ladder(self.executables, benchexec)
        results = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: QUIET,
        )

        # First-failure stop: sf0 passes, sf1 fails typed, sf2 never starts.
        self.assertEqual([r["status"] for r in results], ["passed", "failed"])
        self.assertTrue(gdc_rung.ladder_finished(ladder.spec, results))
        self.assertEqual(len(benchexec.stages), 6)
        self.assertEqual(sorted(self.output.glob("snb-interactive-sf2-*")), [])
        # The default 16-core profile: its definition, limits and label.
        self.assertEqual(set(benchexec.definitions), {("graphforge-gdc-rung-phase-v1", "16")})
        for result in results:
            self.assertEqual((result["core_profile"], result["limits"]["cores"]), ("16-core", 16))

        passed, failed = results
        # Three BenchExec documents per rung, each the schema-valid authority.
        validator = Draft202012Validator(
            json.loads((ROOT / "schemas/benchexec-run-evidence.json").read_text())
        )
        for phase in gdc_rung.PHASES:
            name = passed["phases"][phase]["benchexec_document"]
            self.assertEqual(name, f"snb-interactive-sf0-{phase}-benchexec.json")
            document = json.loads((self.output / name).read_text())
            self.assertEqual(list(validator.iter_errors(document)), [])
            self.assertEqual(document["outcome"], "passed")
            self.assertEqual(document["graphforge"]["phase"], phase)
            self.assertGreater(document["graphforge"]["peak_rss_bytes"], 0)
        for name, digest in passed["documents"].items():
            self.assertEqual(digest_of(self.output / name), digest, name)

        # Teardown: every rung leaves an empty work-root inventory.
        for result in results:
            self.assertEqual(result["inventory"], {"empty": True, "entries": []})
            inventory = json.loads(
                (self.output / f"snb-interactive-{result['rung_id']}-inventory.json").read_text()
            )
            self.assertTrue(inventory["empty"])
        self.assertEqual(sorted(p.name for p in (self.work / "workspace").iterdir()), [])

        # Expected counts: listed archive records; the label split of the
        # column-labelled place table is the converter's, summing to the ladder.
        expected = json.loads(
            (self.output / "snb-interactive-sf0-expected-counts.json").read_text()
        )
        self.assertEqual(
            (expected["nodes"], expected["edges"], expected["labels"], expected["types"]),
            (7, 6, {"City": 2, "Country": 1, "Person": 4}, {"IS_LOCATED_IN": 4, "KNOWS": 2}),
        )
        evidence = json.loads((self.output / "snb-interactive-sf0-query-evidence.json").read_text())
        self.assertEqual(evidence["reconciliation"]["status"], "reconciled")
        correctness = json.loads((self.output / "snb-interactive-sf0-correctness.json").read_text())
        self.assertEqual(
            (correctness["status"], correctness["checked"], correctness["matched"]),
            ("passed", 7, 7),
        )
        self.assertEqual(correctness["queries"]["person-components"]["matching"], "equivalence")

        # sf1: the runtime failure and the wrong answer are both recorded,
        # because every query still ran.
        self.assertEqual(failed["failure"]["cause"], "query_failed")
        self.assertEqual(
            [(f["phase"], f["cause"]) for f in failed["failures"]],
            [("query", "query_failed"), ("check", "reference_mismatch")],
        )
        self.assertIn("people-per-city/all", failed["failures"][1]["detail"])
        # The rung says what failed, not only that something did: the driver's own
        # exit message counts failures and names a workspace the teardown deletes.
        self.assertEqual(
            failed["failures"][0]["detail"],
            "unparsable (only): GF_PARSE: parse error at 21..27: expected RParen, found Return",
        )
        failed_evidence = json.loads(
            (self.output / "snb-interactive-sf1-query-evidence.json").read_text()
        )
        self.assertEqual(
            [v["status"] for v in failed_evidence["variants"]], ["measured", "failed", "measured"]
        )
        failed_correctness = json.loads(
            (self.output / "snb-interactive-sf1-correctness.json").read_text()
        )
        self.assertEqual((failed_correctness["checked"], failed_correctness["matched"]), (3, 2))
        self.assertTrue((self.output / "snb-interactive-sf1-query-benchexec-raw").is_dir())
        query_progress = list(
            (self.output / "snb-interactive-sf1-query-benchexec-raw").rglob("query-progress.jsonl")
        )
        self.assertEqual(len(query_progress), 1)
        progress_records = [
            json.loads(line) for line in query_progress[0].read_text(encoding="utf-8").splitlines()
        ]
        self.assertIn("start", {record["gdc_query"] for record in progress_records})
        self.assertIn("end", {record["gdc_query"] for record in progress_records})

        # The card headlines sf0 and names what stopped sf1.
        paths = write_card(ROOT, ladder.spec, self.output)
        text = paths["text"].read_text(encoding="utf-8")
        card = json.loads(paths["json"].read_text(encoding="utf-8"))
        self.assertEqual(render_card(card), text)
        lines = text.splitlines()
        self.assertRegex(
            lines[0],
            r"^GraphForge \S+ \(f013587f0123\) — GDC snb-interactive, fixture SF0, unaudited$",
        )
        self.assertEqual(
            lines[1],
            "These are not LDBC Benchmark Results. Read-only fixture queries over the "
            "bulk-load snapshot; the update stream is refused.",
        )
        self.assertEqual([line.split(":")[0] for line in lines[2:12]], list(CARD_LABELS))
        for line in lines[2:12]:
            self.assertRegex(line, r"^[A-Z][A-Za-z ]+: +\S")
            self.assertEqual(line.index(line.split(":", 1)[1].strip()), 14, line)
        by_label = {line.split(":", 1)[0]: line.split(":", 1)[1].strip() for line in lines[2:12]}
        self.assertEqual(
            by_label["Graph"],
            "7 nodes / 6 edges loaded (LDBC published: 8 / 6 whole network, snapshot exact match)",
        )
        self.assertEqual(
            by_label["Coverage"],
            "4/5 queries; refused: IU1 (interactive_update_stream_not_exposed)",
        )
        self.assertEqual(
            by_label["Correctness"],
            "7/7 supported results match the rung fixture's hand-derived answers",
        )
        self.assertEqual(by_label["Next rung"], "fixture SF1 — typed failure (query_failed)")
        self.assertIn("CC-BY 4.0", lines[-1])
        variances = lines[lines.index("Variances:") + 1 : -1]
        self.assertEqual(
            [line.split(" (")[0] for line in variances],
            ["  - scope", "  - rewrite", "  - discrepancy"],
        )
        self.assertIn("(person): Fixture: one person arrives", variances[2])
        load = json.loads((self.output / "snb-interactive-sf0-load-benchexec.json").read_text())
        self.assertEqual(card["load"]["wall_seconds"], load["authority"]["wall_seconds"])
        self.assertEqual(card["peak_rss"]["load_bytes"], load["graphforge"]["peak_rss_bytes"])
        self.assertGreater(card["on_disk_bytes"], 0)
        self.assertEqual(card["latency"]["samples"], 7)
        self.assertEqual(card["core_profile"], "16-core")
        self.assertTrue(by_label["Hardware"].endswith("; 16-core profile"), by_label["Hardware"])

        # Resuming a finished ladder launches nothing and changes nothing.
        again = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: self.fail("a finished ladder launches nothing"),
        )
        self.assertEqual(again, results)
        self.assertEqual(len(benchexec.stages), 6)
        with self.assertRaises(FileExistsError):
            write_card(ROOT, ladder.spec, self.output)

    def test_an_eight_core_ladder_runs_its_own_definition_and_never_mixes_on_a_card(
        self,
    ) -> None:
        benchexec = FakeBenchExec()
        ladder = self.ladder(
            self.executables, benchexec, core_profile=gdc_rung.CORE_PROFILES["8-core"]
        )
        results = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: QUIET,
        )
        self.assertEqual([r["status"] for r in results], ["passed", "failed"])
        # Every phase staged the 8-core definition; nothing else about the method moved.
        self.assertEqual(benchexec.definitions, [("graphforge-gdc-rung-phase-8-core-v1", "8")] * 6)
        for result in results:
            self.assertEqual(result["core_profile"], "8-core")
            self.assertEqual(
                result["limits"],
                {
                    "wall_seconds": gdc_rung.MAXIMUM_WALL_SECONDS,
                    "query_timeout_seconds": ladder.spec.document["query_timeout_seconds"],
                    "memory_bytes": 4 * 1024**3,
                    "cores": 8,
                },
            )
        for phase in gdc_rung.PHASES:
            document = json.loads(
                (self.output / f"snb-interactive-sf0-{phase}-benchexec.json").read_text()
            )
            self.assertEqual(document["limits"]["cores"], list(range(8)))
            self.assertEqual(document["limits"]["memory_bytes"], gdc_rung.MEMORY_LIMIT_BYTES)

        # A ladder whose rungs ran under different profiles builds no card.
        sf1 = self.output / "snb-interactive-sf1-result.json"
        original = sf1.read_bytes()
        mixed = json.loads(original)
        mixed["core_profile"], mixed["limits"]["cores"] = "16-core", 16
        sf1.write_text(json.dumps(mixed), encoding="utf-8")
        with self.assertRaises(CardError) as refused:
            write_card(ROOT, ladder.spec, self.output)
        self.assertEqual(refused.exception.cause, "core_profile_mixed")
        self.assertEqual(sorted(self.output.glob("*-card.*")), [])
        sf1.write_bytes(original)

        # The card names the profile it was measured under.
        card = json.loads(write_card(ROOT, ladder.spec, self.output)["json"].read_text())
        self.assertEqual(card["core_profile"], "8-core")
        self.assertIn("; 8-core profile\n", render_card(card))

    def test_the_spec_query_timeout_reaches_the_driver_and_the_result(self) -> None:
        tasks: list[tuple[str, dict[str, Any]]] = []
        run_phase = gdc_rung.run_phase

        def spy(rung: Any, name: str, task: dict[str, Any], wall_seconds: int) -> Any:
            tasks.append((name, task))
            return run_phase(rung, name, task, wall_seconds)

        ladder = self.ladder(self.executables, FakeBenchExec())
        timeout = ladder.spec.document["query_timeout_seconds"]
        self.assertEqual(timeout, 120)
        with patch.object(gdc_rung, "run_phase", spy):
            results = gdc_rung.climb(
                ladder,
                reserved_headroom_bytes=0,
                quiet_host_wait_seconds=0,
                through="sf0",
                quiet_host=lambda _wait: QUIET,
            )
        self.assertEqual([r["status"] for r in results], ["passed"])
        self.assertEqual(results[0]["limits"]["query_timeout_seconds"], timeout)
        self.assertEqual(results[0]["claim"], "engineering_evidence_only")
        query_tasks = [task for name, task in tasks if name == "query"]
        self.assertEqual([task["query_timeout_seconds"] for task in query_tasks], [timeout])
        evidence = json.loads((self.output / "snb-interactive-sf0-query-evidence.json").read_text())
        self.assertEqual(evidence["query_timeout_seconds"], timeout)

    def test_a_phase_whose_own_cgroup_swapped_fails_naming_and_retaining_the_counters(
        self,
    ) -> None:
        ladder = self.ladder(self.executables, FakeBenchExec(swap="swapped"))
        results = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: QUIET,
        )
        self.assertEqual(
            results[0]["failure"],
            {
                "phase": "convert",
                "cause": "phase_swapped",
                "detail": "the phase's own cgroup paged out (benchmark_fake: pswpout 7 pages, "
                "swap peak 28672 bytes); see phase-cgroup-swap.json",
            },
        )
        retained = (
            self.output / "snb-interactive-sf0-convert-benchexec-raw" / "phase-cgroup-swap.json"
        )
        self.assertEqual(
            json.loads(retained.read_text())["runs"]["benchmark_fake"]["pswpout_pages"], 7
        )

    def test_a_phase_whose_cgroup_was_never_observed_fails_rather_than_passes(self) -> None:
        ladder = self.ladder(self.executables, FakeBenchExec(swap=None))
        results = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: QUIET,
        )
        failure = results[0]["failure"]
        self.assertEqual(
            (failure["phase"], failure["cause"]), ("teardown", "phase_tree_unverified")
        )

    def test_a_hung_benchexec_fails_typed_with_the_supervisor_reason(self) -> None:
        class Hung(FakeBenchExec):
            def __call__(self, stage: Path, *args: Any) -> int:
                super().__call__(stage, *args)
                (stage / "raw" / HUNG_EVIDENCE).write_text(
                    json.dumps({"reason": "BenchExec did not exit within 120 s"}), encoding="utf-8"
                )
                return HUNG_STATUS

        ladder = self.ladder(self.executables, Hung())
        results = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: QUIET,
        )
        self.assertEqual(
            results[0]["failure"],
            {
                "phase": "convert",
                "cause": "benchexec_hung",
                "detail": "BenchExec did not exit within 120 s; the process group was killed",
            },
        )

    def test_a_phase_stopped_at_the_memory_limit_fails_typed_with_the_peak(self) -> None:
        ladder = self.ladder(self.executables, FakeBenchExec(termination="memory"))
        results = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: QUIET,
        )
        self.assertEqual(len(results), 1)
        failure = results[0]["failure"]
        self.assertEqual((failure["phase"], failure["cause"]), ("convert", "memory_limit_exceeded"))
        self.assertRegex(
            failure["detail"],
            r"^BenchExec stopped the phase at its 4294967296 byte memory limit; "
            r"BenchExec memory \d+, process peak RSS \d+$",
        )
        self.assertTrue(results[0]["inventory"]["empty"])

    def test_a_phase_stopped_at_the_wall_fails_typed_and_still_tears_down(self) -> None:
        ladder = self.ladder(self.executables, FakeBenchExec(termination="walltime"))
        results = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: QUIET,
        )
        self.assertEqual(len(results), 1)
        self.assertEqual(
            (results[0]["status"], results[0]["failure"]["phase"], results[0]["failure"]["cause"]),
            ("failed", "convert", "rung_wall_exceeded"),
        )
        self.assertTrue(results[0]["inventory"]["empty"])
        with self.assertRaises(CardError) as error:
            write_card(ROOT, ladder.spec, self.output)
        self.assertEqual(error.exception.cause, "no_passing_rung")


class LadderControlTests(Scratch):
    """Admission, launch and teardown paths that need no real binaries."""

    def setUp(self) -> None:
        super().setUp()
        tools = self.scratch / "tools"
        tools.mkdir()
        for name in ("gf", "driver"):
            path = tools / name
            path.write_text("#!/bin/sh\necho graphforge 0.0.0-test\n", encoding="utf-8")
            path.chmod(0o755)
        self.executables = gdc_rung.GdcExecutables(
            gf=tools / "gf", driver=tools / "driver", benchexec_python=Path(sys.executable)
        )

    def test_a_refused_admission_records_not_admitted_and_stops(self) -> None:
        benchexec = FakeBenchExec()
        ladder = self.ladder(self.executables, benchexec)
        results = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=10**18,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: QUIET,
        )
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["status"], "not_admitted")
        self.assertEqual(results[0]["failure"]["cause"], "work_root_capacity_refused")
        self.assertEqual(benchexec.stages, [])
        self.assertTrue(gdc_rung.ladder_finished(ladder.spec, results))

    def failed_acquisition_ladder(self, *, diagnostic: bool) -> gdc_rung.Ladder:
        """A ladder whose first rung fails fast, with no binary or archive needed."""

        def wrong_bytes(_url: str) -> contextlib.AbstractContextManager[io.BytesIO]:
            return contextlib.closing(io.BytesIO(b"not the pinned archive"))

        return self.ladder(
            self.executables, FakeBenchExec(), opener=wrong_bytes, diagnostic=diagnostic
        )

    def climb(self, ladder: gdc_rung.Ladder, **options: Any) -> list[dict[str, Any]]:
        return gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=options.pop("quiet_host", lambda _wait: QUIET),
            **options,
        )

    def test_a_rung_result_carries_the_spec_query_timeout(self) -> None:
        ladder = self.failed_acquisition_ladder(diagnostic=False)
        results = self.climb(ladder)
        self.assertEqual(
            results[0]["limits"]["query_timeout_seconds"],
            ladder.spec.document["query_timeout_seconds"],
        )
        self.assertEqual(results[0]["claim"], "engineering_evidence_only")
        self.assertEqual(results[0]["launch_host"], QUIET)

    def test_a_diagnostic_climb_never_waits_for_a_quiet_host_and_is_never_card_evidence(
        self,
    ) -> None:
        ladder = self.failed_acquisition_ladder(diagnostic=True)
        results = self.climb(
            ladder, quiet_host=lambda _wait: self.fail("a diagnostic climb skips the quiet host")
        )
        self.assertEqual(results[0]["claim"], "diagnostic_only")
        self.assertEqual(results[0]["launch_host"], {"skipped": "diagnostic"})
        published = json.loads((self.output / "snb-interactive-sf0-result.json").read_text())
        schema = json.loads((ROOT / "schemas/gdc-rung-result.json").read_text())
        self.assertEqual(list(Draft202012Validator(schema).iter_errors(published)), [])
        self.assertEqual(published["claim"], "diagnostic_only")
        # No card is built from it, by the card writer or by the render command.
        with self.assertRaises(CardError) as refused:
            write_card(ROOT, ladder.spec, self.output)
        self.assertEqual(refused.exception.cause, "diagnostic_run")
        self.assertEqual(sorted(self.output.glob("*-card.*")), [])
        # A certified climb never resumes over diagnostic results.
        certified = self.ladder(self.executables, FakeBenchExec())
        with self.assertRaises(gdc_rung.LadderError) as mismatch:
            self.climb(certified)
        self.assertEqual(mismatch.exception.cause, "ladder_claim_mismatch")

    def test_a_diagnostic_climb_never_resumes_over_certified_results(self) -> None:
        self.climb(self.failed_acquisition_ladder(diagnostic=False))
        diagnostic = self.failed_acquisition_ladder(diagnostic=True)
        with self.assertRaises(gdc_rung.LadderError) as mismatch:
            self.climb(
                diagnostic, quiet_host=lambda _wait: self.fail("nothing launches on a mismatch")
            )
        self.assertEqual(mismatch.exception.cause, "ladder_claim_mismatch")

    def test_a_climb_never_resumes_over_another_core_profile(self) -> None:
        self.climb(self.failed_acquisition_ladder(diagnostic=False))
        eight = self.ladder(
            self.executables,
            FakeBenchExec(),
            core_profile=gdc_rung.CORE_PROFILES["8-core"],
        )
        with self.assertRaises(gdc_rung.LadderError) as mismatch:
            self.climb(eight, quiet_host=lambda _wait: self.fail("nothing launches on a mismatch"))
        self.assertEqual(mismatch.exception.cause, "ladder_core_profile_mismatch")
        self.assertIn("16-core", str(mismatch.exception))

    def test_a_result_records_its_profile_and_the_schema_ties_it_to_the_cores(self) -> None:
        self.climb(
            self.ladder(
                self.executables,
                FakeBenchExec(),
                opener=lambda _url: contextlib.closing(io.BytesIO(b"not the pinned archive")),
                core_profile=gdc_rung.CORE_PROFILES["8-core"],
            )
        )
        published = json.loads((self.output / "snb-interactive-sf0-result.json").read_text())
        self.assertEqual((published["core_profile"], published["limits"]["cores"]), ("8-core", 8))
        validator = Draft202012Validator(
            json.loads((ROOT / "schemas/gdc-rung-result.json").read_text())
        )
        self.assertEqual(list(validator.iter_errors(published)), [])
        for profile, cores in (("8-core", 16), ("16-core", 8)):
            mislabelled = {**published, "core_profile": profile}
            mislabelled["limits"] = {**published["limits"], "cores": cores}
            self.assertNotEqual(list(validator.iter_errors(mislabelled)), [], profile)
        unlabelled = {key: value for key, value in published.items() if key != "core_profile"}
        self.assertNotEqual(list(validator.iter_errors(unlabelled)), [])

    def test_a_busy_host_launches_nothing_and_records_nothing(self) -> None:
        ladder = self.ladder(self.executables, FakeBenchExec())

        def busy(_wait: int) -> dict[str, Any]:
            raise HostRunError("host_not_quiet: busy processes ['cargo'], peak busy cores 9")

        with self.assertRaises(gdc_rung.LadderError) as error:
            gdc_rung.climb(
                ladder, reserved_headroom_bytes=0, quiet_host_wait_seconds=0, quiet_host=busy
            )
        self.assertEqual(error.exception.cause, "host_not_quiet")
        self.assertEqual(list(self.output.iterdir()), [])

    def test_debris_in_the_work_root_fails_teardown(self) -> None:
        def wrong_bytes(_url: str) -> contextlib.AbstractContextManager[io.BytesIO]:
            return contextlib.closing(io.BytesIO(b"not the pinned archive"))

        ladder = self.ladder(self.executables, FakeBenchExec(), opener=wrong_bytes)
        (self.work / "workspace").mkdir()
        (self.work / "workspace" / "leftover").write_bytes(b"x")
        results = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: QUIET,
        )
        self.assertEqual(
            [(f["phase"], f["cause"]) for f in results[0]["failures"]],
            [("acquisition", "checksum_mismatch"), ("teardown", "teardown_incomplete")],
        )
        self.assertEqual(
            results[0]["inventory"],
            {"empty": False, "entries": ["workspace/leftover"]},
        )

    def test_phase_tmp_cache_leftovers_are_removed_with_the_rung_workspace(self) -> None:
        ladder = self.ladder(self.executables, FakeBenchExec())
        rung = gdc_rung.Rung(ladder, {"id": "sf0", "label": "SF0"})
        cache = rung.workspace / "tmp" / "graphforge-adjacency-cache-leftover"
        cache.mkdir(parents=True)
        (cache / "buffer").write_bytes(b"partial query cache")
        inventory = gdc_rung._teardown(rung)
        self.assertEqual(inventory, {"empty": True, "entries": []})
        self.assertFalse(rung.workspace.exists())

    def test_run_phase_preserves_stage_and_tmp_when_cgroup_stays_populated(self) -> None:
        stage_seen: list[Path] = []
        cgroup = self.scratch / "benchmark-populated"
        cgroup.mkdir()
        (cgroup / "cgroup.procs").write_text("123\n", encoding="ascii")
        (cgroup / "cgroup.events").write_text("populated 1\n", encoding="ascii")

        def benchexec(stage: Path, *_args: Any) -> int:
            stage_seen.append(stage)
            (stage / "raw").mkdir()
            (stage / phase_cgroup.EVIDENCE_NAME).write_text(
                json.dumps(
                    {
                        "schema": phase_cgroup.SCHEMA,
                        "samples": 1,
                        "cgroup_paths": {"benchmark_populated": str(cgroup)},
                        "runs": {},
                    }
                ),
                encoding="utf-8",
            )
            return 0

        ladder = self.ladder(self.executables, benchexec)
        self.output.mkdir(exist_ok=True)
        rung = gdc_rung.Rung(ladder, {"id": "sf0", "label": "SF0"})
        rung.workspace.mkdir(parents=True)
        real_wait = gdc_rung.wait_for_phase_trees_state
        with patch(
            "graphforge_bench.gdc_rung.wait_for_phase_trees_state",
            side_effect=lambda paths: real_wait(paths, timeout_seconds=0),
        ):
            gdc_rung.run_phase(rung, "query", {"phase": "query"}, 10)
        gdc_rung._teardown(rung)
        stage = stage_seen[0]
        self.assertTrue(stage.exists())
        self.assertTrue(stage.parent.exists())
        self.assertTrue(rung.workspace.exists())
        self.assertTrue(rung.phase_tree_alive)
        self.assertIn("phase_tree_alive", [failure["cause"] for failure in rung.failures])

    def test_run_phase_preserves_stage_when_cgroup_path_is_unknown(self) -> None:
        stage_seen: list[Path] = []

        def benchexec(stage: Path, *_args: Any) -> int:
            stage_seen.append(stage)
            (stage / "raw").mkdir()
            (stage / phase_cgroup.EVIDENCE_NAME).write_text(
                json.dumps({"schema": phase_cgroup.SCHEMA, "samples": 0, "runs": {}}),
                encoding="utf-8",
            )
            return 0

        ladder = self.ladder(self.executables, benchexec)
        self.output.mkdir(exist_ok=True)
        rung = gdc_rung.Rung(ladder, {"id": "sf0", "label": "SF0"})
        rung.workspace.mkdir(parents=True)
        gdc_rung.run_phase(rung, "query", {"phase": "query"}, 10)
        gdc_rung._teardown(rung)
        self.assertTrue(stage_seen[0].exists())
        self.assertTrue(stage_seen[0].parent.exists())
        self.assertTrue(rung.workspace.exists())
        self.assertTrue(rung.phase_tree_unverified)
        self.assertIn("phase_tree_unverified", [failure["cause"] for failure in rung.failures])

    def test_live_phase_tree_blocks_all_teardown_cleanup(self) -> None:
        ladder = self.ladder(self.executables, FakeBenchExec())
        rung = gdc_rung.Rung(ladder, {"id": "sf0", "label": "SF0"})
        rung.workspace.mkdir(parents=True)
        cgroup = self.scratch / "benchmark_fake"
        cgroup.mkdir()
        (cgroup / "cgroup.procs").write_text("123\n", encoding="ascii")
        (cgroup / "cgroup.events").write_text("populated 1\n", encoding="ascii")
        rung.phase_cgroups.append(cgroup)
        with patch("graphforge_bench.gdc_rung.wait_for_phase_trees_state", return_value="alive"):
            inventory = gdc_rung._teardown(rung)
        self.assertTrue(rung.workspace.exists())
        self.assertEqual(rung.failures[0]["cause"], "phase_tree_alive")
        self.assertFalse(inventory["empty"])

    def test_nested_populated_cgroup_blocks_workspace_reclaim(self) -> None:
        ladder = self.ladder(self.executables, FakeBenchExec())
        rung = gdc_rung.Rung(ladder, {"id": "sf0", "label": "SF0"})
        rung.workspace.mkdir(parents=True)
        cgroup = self.scratch / "benchmark_nested"
        child = cgroup / "delegate_child"
        child.mkdir(parents=True)
        (cgroup / "cgroup.procs").write_text("", encoding="ascii")
        (child / "cgroup.procs").write_text("123\n", encoding="ascii")
        (cgroup / "cgroup.events").write_text("populated 1\n", encoding="ascii")
        rung.phase_cgroups.append(cgroup)
        real_state = gdc_rung.wait_for_phase_trees_state
        with patch(
            "graphforge_bench.gdc_rung.wait_for_phase_trees_state",
            side_effect=lambda paths: real_state(paths, timeout_seconds=0),
        ):
            inventory = gdc_rung._teardown(rung)
        self.assertTrue(rung.workspace.exists())
        self.assertEqual(rung.failures[0]["cause"], "phase_tree_alive")
        self.assertFalse(inventory["empty"])

    def test_exception_during_benchexec_publishes_unverified_result_and_keeps_workspace(
        self,
    ) -> None:
        def interrupted(*_args: Any) -> int:
            raise RuntimeError("supervisor interrupted")

        ladder = self.ladder(self.executables, interrupted)
        results = gdc_rung.climb(
            ladder,
            reserved_headroom_bytes=0,
            quiet_host_wait_seconds=0,
            quiet_host=lambda _wait: QUIET,
        )
        result = results[0]
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["failure"]["cause"], "phase_tree_unverified")
        self.assertTrue((self.work / "workspace" / "gdc-snb-interactive-sf0").exists())
        self.assertTrue((self.output / "snb-interactive-sf0-result.json").is_file())

    def test_phase_tmp_left_by_phase_is_empty_after_teardown_inventory(self) -> None:
        cgroup = self.scratch / "benchmark-clean"
        cgroup.mkdir()
        (cgroup / "cgroup.events").write_text("populated 0\n", encoding="ascii")

        def leaves_cache(stage: Path, *_args: Any) -> int:
            launcher = stage / "bin" / gdc_rung.LAUNCHER_NAME
            tmp_line = next(
                line
                for line in launcher.read_text(encoding="utf-8").splitlines()
                if line.startswith("export TMPDIR=")
            )
            phase_tmp = Path(shlex.split(tmp_line.partition("=")[2])[0])
            cache = phase_tmp / "graphforge-adjacency-cache-leftover"
            cache.mkdir()
            (cache / "buffer").write_bytes(b"partial query cache")
            (stage / "raw").mkdir()
            (stage / phase_cgroup.EVIDENCE_NAME).write_text(
                json.dumps(
                    {
                        "schema": phase_cgroup.SCHEMA,
                        "samples": 1,
                        "cgroup_paths": {"benchmark_clean": str(cgroup)},
                        "runs": {},
                    }
                ),
                encoding="utf-8",
            )
            return 0

        ladder = self.ladder(self.executables, leaves_cache)
        self.output.mkdir(exist_ok=True)
        rung = gdc_rung.Rung(ladder, {"id": "sf0", "label": "SF0"})
        rung.workspace.mkdir(parents=True)
        gdc_rung.run_phase(rung, "query", {"phase": "query"}, 10)
        inventory = gdc_rung._teardown(rung)
        self.assertEqual(inventory, {"empty": True, "entries": []})

    def test_json_progress_ignores_torn_final_line_and_preserves_escaped_ids(self) -> None:
        progress = self.scratch / "progress.jsonl"
        progress.write_text(
            json.dumps(
                {
                    "gdc_query": "start",
                    "query_id": 'BI "two"',
                    "binding_id": "line one",
                    "phase": "run-10",
                }
            )
            + "\n"
            + json.dumps(
                {
                    "gdc_query": "end",
                    "query_id": 'BI "two"',
                    "binding_id": "line one",
                    "phase": "run-10",
                    "latency_ns": 10,
                    "rows": 2,
                }
            )
            + "\n"
            + json.dumps(
                {
                    "gdc_query": "start",
                    "query_id": "run-10",
                    "binding_id": "a " + "x" * 8000,
                    "phase": "run-3",
                }
            )
            + "\n"
            + '{"gdc_query":"start","query_id":"run-1","phase":"run-1',
            encoding="utf-8",
        )
        self.assertEqual(
            gdc_rung._in_flight_query(progress),
            {"query_id": "run-10", "binding_id": "a " + "x" * 8000, "phase": "run-3"},
        )
        progress.write_text('{"gdc_query":"start","query_id":"run-10', encoding="utf-8")
        self.assertIsNone(gdc_rung._in_flight_query(progress))

    def test_child_progress_write_survives_sigkill_mid_query(self) -> None:
        progress = self.scratch / "progress.jsonl"
        code = (
            "import json, os, time; "
            "fd=os.open(os.environ['GF_GDC_PROGRESS_PATH'], "
            "os.O_CREAT|os.O_APPEND|os.O_WRONLY, 0o600); "
            "record={'gdc_query':'start','query_id':'BI9','binding_id':'line 7','phase':'run-2'}; "
            "os.write(fd, json.dumps(record).encode()+b'\\n'); "
            "time.sleep(30)"
        )
        child = subprocess.Popen(
            [sys.executable, "-c", code], env={**os.environ, "GF_GDC_PROGRESS_PATH": str(progress)}
        )
        self.addCleanup(lambda: child.poll() is None and child.kill())
        # Wait for the complete record, not for the file: the child creates the
        # file before it writes, and a kill in between leaves it empty.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and not (
            progress.exists() and progress.read_bytes().endswith(b"\n")
        ):
            time.sleep(0.01)
        os.kill(child.pid, signal.SIGKILL)
        child.wait(timeout=5)
        self.assertEqual(
            gdc_rung._in_flight_query(progress),
            {"query_id": "BI9", "binding_id": "line 7", "phase": "run-2"},
        )

    def test_no_query_progress_is_null(self) -> None:
        self.assertIsNone(gdc_rung._in_flight_query(self.scratch / "absent.jsonl"))

    def test_in_flight_failure_detail_is_bounded_for_a_long_binding_id(self) -> None:
        detail = gdc_rung._in_flight_detail(
            "failure detail " * 300,
            {"query_id": "BI1", "binding_id": "x" * 8000, "phase": "run-1"},
        )
        self.assertLessEqual(len(detail), 2048)
        self.assertIn("in-flight BI1/", detail)

    def test_an_interrupted_attempt_is_not_overwritten(self) -> None:
        ladder = self.ladder(self.executables, FakeBenchExec())
        self.output.mkdir(exist_ok=True)
        (self.output / "snb-interactive-sf0-convert-benchexec.json").write_text("{}")
        with self.assertRaises(gdc_rung.LadderError) as error:
            gdc_rung.climb(
                ladder,
                reserved_headroom_bytes=0,
                quiet_host_wait_seconds=0,
                quiet_host=lambda _wait: QUIET,
            )
        self.assertEqual(error.exception.cause, "existing_attempt_requires_inspection")

    def test_evidence_inside_the_work_root_is_refused(self) -> None:
        with self.assertRaises(gdc_rung.LadderError) as error:
            gdc_rung.prepare(
                root=ROOT,
                ladder_path=LADDER,
                output_dir=self.work / "evidence",
                work_root=self.work,
                cache_root=self.cache,
                executables=self.executables,
                commit=COMMIT,
                host_label="CI-RUNNER",
                storage_medium="SSD",
            )
        self.assertEqual(error.exception.cause, "output_dir_inside_work_root")


class CoreProfileAdmissionTests(Scratch):
    """A host short of the profile's cores is refused before anything is written."""

    def run_cli(self, *extra: str, cores: int) -> tuple[int, dict[str, Any]]:
        stderr = io.StringIO()
        with (
            patch.object(gdc_rung, "available_cores", return_value=cores),
            patch.object(gdc_rung, "prepare", side_effect=AssertionError("prepared")),
            patch.object(gdc_rung, "_native_authority", side_effect=AssertionError("admitted")),
            contextlib.redirect_stderr(stderr),
        ):
            status = gdc_rung.main(
                [
                    "run",
                    "--ladder",
                    str(LADDER),
                    "--output-dir",
                    str(self.output),
                    "--work-root",
                    str(self.work),
                    "--dataset-cache",
                    str(self.cache),
                    "--gf",
                    str(self.scratch / "absent" / "gf"),
                    "--driver",
                    str(self.scratch / "absent" / "driver"),
                    *extra,
                ]
            )
        return status, json.loads(stderr.getvalue())["error"]

    def test_a_core_shortfall_is_a_typed_refusal_that_leaves_the_work_root_clean(self) -> None:
        # The default profile is 16-core; an 8-CPU host is refused at admission.
        status, error = self.run_cli(cores=8)
        self.assertEqual(status, 2)
        self.assertEqual(error["cause"], "host_cores_insufficient")
        self.assertIn("16-core profile needs 16 CPU cores and this host offers 8", error["message"])
        self.assertIn("profiles that fit: 8-core", error["message"])
        # Nothing was resolved, written or launched: no authority directory, no
        # workspace, and no evidence directory.
        self.assertEqual(list(self.work.iterdir()), [])
        self.assertFalse(self.output.exists())
        status, error = self.run_cli("--core-profile", "8-core", cores=4)
        self.assertEqual((status, error["cause"]), (2, "host_cores_insufficient"))
        self.assertIn("profiles that fit: none", error["message"])
        self.assertEqual(list(self.work.iterdir()), [])

    def test_a_profile_the_host_fits_passes_admission(self) -> None:
        # Admission passes, so the run reaches executable resolution (absent here).
        for profile, cores in (("8-core", 8), ("8-core", 16), ("16-core", 16)):
            status, error = self.run_cli("--core-profile", profile, cores=cores)
            self.assertEqual((status, error["cause"]), (2, "execution_failed"), profile)
        self.assertEqual(list(self.work.iterdir()), [])

    def test_the_available_cores_are_this_process_cpu_set(self) -> None:
        self.assertEqual(gdc_rung.available_cores(), len(os.sched_getaffinity(0)))


class CoreProfileDefinitionTests(unittest.TestCase):
    """Each profile's definition differs from the 16-core one in its cores and name only."""

    def test_profiles_change_only_the_cores(self) -> None:
        self.assertEqual(gdc_rung.DEFAULT_CORE_PROFILE.id, "16-core")
        self.assertEqual(gdc_rung.DEFAULT_CORE_PROFILE.definition, gdc_rung.DEFINITION)
        reference = ET.parse(ROOT / "definitions" / f"{gdc_rung.DEFINITION}.xml").getroot()
        self.assertEqual(reference.attrib["cpuCores"], "16")
        for profile in gdc_rung.CORE_PROFILES.values():
            path = ROOT / "definitions" / f"{profile.definition}.xml"
            definition = ET.parse(path).getroot()
            self.assertEqual(definition.attrib["cpuCores"], str(profile.cores), profile.id)
            self.assertEqual(
                {k: v for k, v in definition.attrib.items() if k != "cpuCores"},
                {k: v for k, v in reference.attrib.items() if k != "cpuCores"},
            )
            self.assertNotIn("memlimit", path.read_text(encoding="utf-8"))
            (rundefinition,) = definition.findall("rundefinition")
            self.assertEqual(rundefinition.attrib["name"], profile.definition)
            self.assertEqual(
                ET.tostring(rundefinition.find("tasks")),
                ET.tostring(reference.find("rundefinition/tasks")),
            )

    def test_the_producer_digest_binds_every_profile_definition(self) -> None:
        with tempfile.TemporaryDirectory(prefix="gdc-producer-") as raw:
            copy = Path(raw) / "benchmarks"
            for name in ("harness", "definitions", "schemas"):
                shutil.copytree(
                    ROOT / name, copy / name, ignore=shutil.ignore_patterns("__pycache__")
                )
            for name in ("pyproject.toml", "uv.lock"):
                shutil.copyfile(ROOT / name, copy / name)
            before = gdc_rung.gdc_producer_digest(copy)
            eight = copy / "definitions" / "graphforge-gdc-rung-phase-8-core-v1.xml"
            eight.write_text(eight.read_text().replace('cpuCores="8"', 'cpuCores="6"'))
            self.assertNotEqual(gdc_rung.gdc_producer_digest(copy), before)


PASSED_RUN = {"timed_out": False, "termination_reason": None}
PASSED_TELEMETRY = {"failure": None, "peak_rss_bytes": 1024}


class PhaseClassificationTests(unittest.TestCase):
    def classify(
        self,
        measured: Any = PASSED_RUN,
        telemetry: Any = PASSED_TELEMETRY,
        document: Any = None,
        swapped: bool | None = False,
    ) -> Any:
        return gdc_rung.classify_phase(
            measured, telemetry, document or {"outcome": "passed"}, swapped=swapped
        )

    def test_each_limit_and_failure_has_its_typed_cause(self) -> None:
        self.assertIsNone(self.classify())
        cause = lambda **kwargs: self.classify(**kwargs)[0]  # noqa: E731
        self.assertEqual(cause(measured=None), "benchexec_failed")
        self.assertEqual(
            cause(measured={"timed_out": True, "termination_reason": "walltime"}),
            "rung_wall_exceeded",
        )
        self.assertEqual(
            cause(measured={"timed_out": False, "termination_reason": "memory"}),
            "memory_limit_exceeded",
        )
        self.assertEqual(cause(telemetry=None), "phase_telemetry_missing")
        self.assertEqual(
            cause(
                telemetry={"failure": {"cause": "count_mismatch", "step": "query", "detail": ""}}
            ),
            "count_mismatch",
        )
        # The 4 GiB envelope is the process peak, not BenchExec's cgroup ceiling.
        self.assertEqual(
            cause(telemetry={"failure": None, "peak_rss_bytes": 4 * 1024**3 + 1}),
            "memory_limit_exceeded",
        )
        self.assertIsNone(self.classify(telemetry={"failure": None, "peak_rss_bytes": 4 * 1024**3}))
        self.assertEqual(cause(swapped=True), "phase_swapped")
        self.assertEqual(cause(swapped=None), "phase_swap_unobserved")
        self.assertEqual(cause(document={"outcome": "exit"}), "benchexec_failed")


class FailedSampleDescriptionTests(unittest.TestCase):
    def test_each_distinct_error_lists_its_bindings_and_stays_bounded(self) -> None:
        def failed(binding: str, code: str, error: str) -> dict[str, Any]:
            return {"binding_id": binding, "status": "failed", "error_code": code, "error": error}

        evidence = {
            "variants": [
                {"query_id": "bfs", "samples": [failed("run-1", "GF_VALIDATION", "too big")] * 1},
                {
                    "query_id": "lcc",
                    "samples": [
                        failed("run-1", "GF_EXECUTION", "iteration limit"),
                        {"binding_id": "run-2", "status": "measured"},
                        failed("run-3", "GF_EXECUTION", "iteration limit"),
                    ],
                },
            ]
        }
        self.assertEqual(
            gdc_rung.describe_failed_samples(evidence),
            "bfs (run-1): GF_VALIDATION: too big; "
            "lcc (run-1, run-3): GF_EXECUTION: iteration limit",
        )
        evidence["variants"][0]["samples"][0]["error"] = "x" * 5000
        self.assertEqual(len(gdc_rung.describe_failed_samples(evidence)), 2048)
        self.assertEqual(gdc_rung.describe_failed_samples({"variants": []}), "")


class QueryTimeoutContractTests(unittest.TestCase):
    def test_a_timed_out_and_an_unrun_sample_read_by_their_cause(self) -> None:
        def failed(binding: str, cause: str, error: str) -> dict[str, Any]:
            return {
                "binding_id": binding,
                "status": "failed",
                "cause": cause,
                "error_code": None,
                "error": error,
            }

        evidence = {
            "variants": [
                {
                    "query_id": "runaway",
                    "samples": [
                        failed(
                            "first",
                            "query_timeout",
                            "no result after 900 s; the variant's process was killed",
                        ),
                        failed(
                            "second",
                            "not_run",
                            "variant abandoned after query_timeout on binding first",
                        ),
                    ],
                }
            ]
        }
        self.assertEqual(
            gdc_rung.describe_failed_samples(evidence),
            "runaway (first): query_timeout: no result after 900 s; "
            "the variant's process was killed; "
            "runaway (second): not_run: variant abandoned after query_timeout on binding first",
        )

    def test_the_query_phase_passes_the_spec_timeout_to_the_driver(self) -> None:
        from graphforge_bench import gdc_phase

        class Recorder:
            def __init__(self) -> None:
                self.argv: list[list[str]] = []

            def step(self, name: str, argv: Any, **_options: Any) -> Any:
                self.argv.append(list(argv))
                return subprocess.CompletedProcess(list(argv), 0, "{}", "")

        phase = Recorder()
        gdc_phase._query(
            {
                "gf": "gf",
                "driver": "driver",
                "project": "p",
                "workload": "w",
                "expected_counts": "e",
                "evidence": "out",
                "results_dir": None,
                "query_timeout_seconds": 900,
            },
            phase,  # type: ignore[arg-type]
        )
        driver = phase.argv[-1]
        self.assertEqual(driver[driver.index("--query-timeout-seconds") + 1], "900")

    def test_every_ladder_spec_declares_a_timeout_and_the_schema_requires_it(self) -> None:
        schema = json.loads((ROOT / "schemas/gdc-scorecard-ladder-spec.json").read_text())
        validator = Draft202012Validator(schema)
        specs = [
            *sorted((ROOT / "profiles" / "gdc").glob("*scorecard-ladder-spec.json")),
            *sorted((ROOT / "fixtures" / "gdc").rglob("*ladder-spec.json")),
        ]
        self.assertGreaterEqual(len(specs), 8)
        for path in specs:
            document = json.loads(path.read_text())
            self.assertEqual(list(validator.iter_errors(document)), [], path.name)
            without = {k: v for k, v in document.items() if k != "query_timeout_seconds"}
            self.assertNotEqual(list(validator.iter_errors(without)), [], path.name)
            self.assertNotEqual(
                list(validator.iter_errors({**document, "query_timeout_seconds": 0})), [], path.name
            )
        declared = {
            path.name: json.loads(path.read_text())["query_timeout_seconds"]
            for path in (ROOT / "profiles" / "gdc").glob("*scorecard-ladder-spec.json")
        }
        self.assertEqual(
            declared,
            {
                "graphalytics-scorecard-ladder-spec.json": 900,
                "snb-bi-scorecard-ladder-spec.json": 600,
                "snb-interactive-scorecard-ladder-spec.json": 300,
                "finbench-transaction-scorecard-ladder-spec.json": 300,
            },
        )


class BenchExecMemoryLimitTests(unittest.TestCase):
    """Each GDC phase runs under the rung envelope; the Graph500 ladder keeps its ceiling."""

    def run_benchexec(self, runner: Any, definition: str = gdc_rung.DEFINITION) -> list[str]:
        with tempfile.TemporaryDirectory(prefix="gdc-limit-") as raw:
            stage = Path(raw)
            (stage / "bin").mkdir()
            _stage_benchmark_xml(ROOT, stage, wall_seconds=60, definition=definition)
            executables = SimpleNamespace(benchexec_python=Path(sys.executable))
            identities = {"benchexec_python_sha256": digest_of(Path(sys.executable))}
            with patch("graphforge_bench.progressive_run.run_bounded") as execute:
                execute.return_value = 0
                runner(stage, executables, identities, Path(raw))
            return list(execute.call_args.args[0])

    def test_a_gdc_phase_runs_under_the_declared_envelope(self) -> None:
        command = self.run_benchexec(gdc_rung.host_benchexec)
        self.assertEqual(
            command[command.index("--memorylimit") + 1], str(gdc_rung.MEMORY_LIMIT_BYTES) + "B"
        )
        self.assertEqual(gdc_rung.MEMORY_LIMIT_BYTES, 4 * 1024**3)
        schema = json.loads((ROOT / "schemas/gdc-rung-result.json").read_text())
        self.assertEqual(
            schema["properties"]["limits"]["properties"]["memory_bytes"]["const"],
            gdc_rung.MEMORY_LIMIT_BYTES,
        )
        # The phase definition declares no second memory limit.
        self.assertNotIn(
            "memlimit", (ROOT / "definitions" / f"{gdc_rung.DEFINITION}.xml").read_text()
        )

    def test_each_profile_runs_its_staged_definition_under_the_same_envelope(self) -> None:
        for profile in gdc_rung.CORE_PROFILES.values():
            command = self.run_benchexec(gdc_rung.host_benchexec, profile.definition)
            self.assertEqual(command[command.index("--rundefinition") + 1], profile.definition)
            self.assertEqual(
                command[command.index("--memorylimit") + 1],
                str(gdc_rung.MEMORY_LIMIT_BYTES) + "B",
            )

    def test_a_staged_definition_outside_the_profiles_is_refused(self) -> None:
        with tempfile.TemporaryDirectory(prefix="gdc-limit-") as raw:
            stage = Path(raw)
            _stage_benchmark_xml(
                ROOT, stage, wall_seconds=60, definition="graphforge-progressive-qualification-v1"
            )
            with self.assertRaises(ControllerError):
                gdc_rung.staged_definition(stage)

    def test_the_progressive_ladder_keeps_its_ceiling(self) -> None:
        command = self.run_benchexec(
            lambda stage, executables, identities, root: _run_benchexec(
                stage, executables, identities, durable_root=root, home=root
            )
        )
        self.assertEqual(command[command.index("--memorylimit") + 1], "96GB")
        self.assertEqual(command.count("--memorylimit"), 1)


class ExpectedCountsTests(unittest.TestCase):
    def spec_for(self, suite: str, rung_id: str, ladder: str) -> Any:
        document = {
            "schema": "graphforge-gdc-scorecard-ladder-spec/1",
            "suite_id": suite,
            "description": "test",
            "profile_root": ".",
            "identity_profile": "scorecard",
            "counts_ladder": ladder,
            "metric_shape": "graphalytics" if suite == "graphalytics" else "queries",
            "query_timeout_seconds": 60,
            "variance_line": "test",
            "attribution": "CC-BY 4.0",
            "variances": [],
            "rungs": [
                {
                    "id": rung_id,
                    "label": rung_id,
                    "dataset_id": rung_id,
                    "input_subdir": None,
                    "workload": "fixtures/gdc/query-fixture/workload.json",
                    "refused": [],
                    "reference": None,
                    "reference_note": "test",
                    "variances": [],
                }
            ],
        }
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as handle:
            json.dump(document, handle)
        self.addCleanup(os.unlink, handle.name)
        return load_ladder_spec(ROOT, Path(handle.name))

    def test_graphalytics_reconciles_to_listed_edges_and_carries_the_discrepancy(self) -> None:
        spec = self.spec_for(
            "graphalytics", "cit-Patents", "profiles/gdc/graphalytics-scorecard-ladder.json"
        )
        counts = expected_counts(spec, "cit-Patents", None)
        self.assertEqual(
            (counts.expected["nodes"], counts.expected["edges"], counts.expected["types"]),
            (3774768, 16518947, {"EDGE": 16518947}),
        )
        self.assertEqual(counts.published, {"nodes": 3774768, "edges": 16518948})
        self.assertEqual([d["subject"] for d in counts.discrepancies], ["cit-Patents"])

    def test_every_real_ldbc_csv_rung_derives_counts_that_sum_to_its_tables(self) -> None:
        for suite in ("snb-bi", "snb-interactive", "finbench-transaction"):
            ladder_path = f"profiles/gdc/{suite}-scorecard-ladder.json"
            ladder = json.loads((ROOT / ladder_path).read_text())
            mapping = json.loads((ROOT / ladder["load_mapping"]).read_text())
            labelled = {t["id"]: t for t in mapping["node_tables"] if t.get("label_column")}
            for rung in ladder["rungs"]:
                spec = self.spec_for(suite, rung["id"], ladder_path)
                listed = {t["table"]: t["listed"] for t in rung["tables"]}
                # A converter manifest that puts every row of a column-labelled
                # table under its first mapped label.
                manifest = {
                    "outputs": [
                        {
                            "table": table,
                            "kind": "nodes",
                            "label": node["label"],
                            "rows": listed[table],
                            "labels": {next(iter(node["label_values"].values())): listed[table]},
                        }
                        for table, node in labelled.items()
                    ]
                }
                counts = expected_counts(spec, rung["id"], manifest)
                nodes = sum(t["listed"] for t in rung["tables"] if t["kind"] == "nodes")
                edges = sum(t["listed"] for t in rung["tables"] if t["kind"] == "edges")
                self.assertEqual(
                    (counts.expected["nodes"], counts.expected["edges"]), (nodes, edges)
                )
                self.assertEqual(sum(counts.expected["types"].values()), edges)
                snapshot = rung.get("published_snapshot_totals")
                if snapshot is not None and "snapshot_totals_discrepancy" not in rung:
                    self.assertEqual(counts.expected["nodes"], snapshot["nodes"])
                broken = json.loads(json.dumps(manifest))
                if broken["outputs"]:
                    first = broken["outputs"][0]
                    label = next(iter(first["labels"]))
                    first["labels"][label] -= 1
                    with self.assertRaises(RungInputError) as error:
                        expected_counts(spec, rung["id"], broken)
                    self.assertEqual(error.exception.cause, "count_mismatch")


class MatchingTests(unittest.TestCase):
    @staticmethod
    def result(columns: list[str], rows: list[list[Any]], ordered: bool = False) -> dict[str, Any]:
        return {
            "columns": [{"name": name, "type": "Utf8"} for name in columns],
            "rows": rows,
            "ordered": ordered,
        }

    def test_exact_respects_order_only_when_the_variant_is_ordered(self) -> None:
        rule = {"matching": "exact"}
        reference = {"columns": ["a"], "rows": [["1"], ["2"]]}
        self.assertTrue(matches(rule, self.result(["a"], [["2"], ["1"]]), reference))
        self.assertFalse(matches(rule, self.result(["a"], [["2"], ["1"]], ordered=True), reference))
        self.assertFalse(matches(rule, self.result(["b"], [["1"], ["2"]]), reference))
        self.assertFalse(matches(rule, self.result(["a"], [["1"], ["3"]]), reference))

    def test_epsilon_is_relative_and_pairs_rows_by_key(self) -> None:
        rule = {"matching": "epsilon", "epsilon": 1e-4, "key": ["id"]}
        reference = {"columns": ["id", "rank"], "rows": [["1", "0.5"], ["2", "Infinity"]]}
        close = self.result(
            ["node_uuid", "id", "rank"], [["u2", "2", "inf"], ["u1", "1", "0.50004"]]
        )
        self.assertTrue(matches(rule, close, reference))
        far = self.result(["id", "rank"], [["1", "0.5001"], ["2", "inf"]])
        self.assertFalse(matches(rule, far, reference))
        missing = self.result(["id", "rank"], [["1", "0.5"]])
        self.assertFalse(matches(rule, missing, reference))

    def test_equivalence_accepts_relabelled_partitions_only(self) -> None:
        rule = {"matching": "equivalence", "key": ["id"], "label": "component"}
        reference = {"columns": ["id", "component"], "rows": [["1", "7"], ["2", "7"], ["3", "9"]]}
        relabelled = self.result(
            ["id", "component", "name"], [["1", "0", "a"], ["2", "0", "b"], ["3", "1", "c"]]
        )
        self.assertTrue(matches(rule, relabelled, reference))
        merged = self.result(["id", "component"], [["1", "0"], ["2", "0"], ["3", "0"]])
        self.assertFalse(matches(rule, merged, reference))
        split = self.result(["id", "component"], [["1", "0"], ["2", "1"], ["3", "2"]])
        self.assertFalse(matches(rule, split, reference))

    def test_a_written_result_must_reproduce_the_measured_digest(self) -> None:
        columns = [{"name": "id", "type": "Int64"}]
        rows = [["1"], ["2"]]
        digest = result_digest(columns, rows, ordered=False)
        evidence = {
            "variants": [
                {
                    "query_id": "q",
                    "samples": [{"binding_id": "b", "status": "measured", "result_sha256": digest}],
                }
            ]
        }
        written = {
            "query_id": "q",
            "binding_id": "b",
            "ordered": False,
            "result_sha256": digest,
            "columns": columns,
            "rows": rows,
        }
        reference = {
            "source": "test",
            "queries": {
                "q": {"matching": "exact", "bindings": {"b": {"columns": ["id"], "rows": rows}}}
            },
        }
        passed = check_reference(
            reference=reference,
            reference_sha256=None,
            evidence=evidence,
            results={("q", "b"): written},
        )
        self.assertEqual((passed["status"], passed["checked"], passed["matched"]), ("passed", 1, 1))
        tampered = {**written, "rows": [["1"], ["3"]]}
        failed = check_reference(
            reference={
                **reference,
                "queries": {
                    "q": {
                        "matching": "exact",
                        "bindings": {"b": {"columns": ["id"], "rows": [["1"], ["3"]]}},
                    }
                },
            },
            reference_sha256=None,
            evidence=evidence,
            results={("q", "b"): tampered},
        )
        self.assertEqual([m["cause"] for m in failed["mismatches"]], ["result_digest_mismatch"])
        self.assertEqual(failed["status"], "failed")
        unmatched = check_reference(
            reference={**reference, "queries": {"other": reference["queries"]["q"]}},
            reference_sha256=None,
            evidence=evidence,
            results={("q", "b"): written},
        )
        self.assertEqual([m["cause"] for m in unmatched["mismatches"]], ["reference_unmatched"])

    def test_a_failed_referenced_sample_reports_its_error_text(self) -> None:
        evidence = {
            "variants": [
                {
                    "query_id": "q",
                    "samples": [
                        {
                            "binding_id": "b",
                            "status": "failed",
                            "cause": "query_failed",
                            "error_code": "GF_VALIDATION",
                            "error": "validation error: node selector topology scan "
                            "exceeds row limit",
                        }
                    ],
                }
            ]
        }
        reference = {
            "source": "test",
            "queries": {
                "q": {"matching": "exact", "bindings": {"b": {"columns": ["id"], "rows": []}}}
            },
        }
        failed = check_reference(
            reference=reference, reference_sha256=None, evidence=evidence, results={}
        )
        self.assertEqual(
            failed["mismatches"],
            [
                {
                    "query_id": "q",
                    "binding_id": "b",
                    "cause": "query_failed",
                    "detail": "GF_VALIDATION: validation error: node selector topology scan "
                    "exceeds row limit",
                }
            ],
        )

    def test_results_written_twice_are_refused(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            document = {
                "schema": "graphforge-gdc-query-result/1",
                "query_id": "q",
                "binding_id": "b",
                "ordered": False,
                "result_sha256": "0" * 64,
                "columns": [],
                "rows": [],
            }
            for name in ("00000000.json", "00000001.json"):
                (directory / name).write_text(json.dumps(document))
            with self.assertRaisesRegex(RungInputError, "written twice"):
                read_results(directory)


class ReclaimTests(unittest.TestCase):
    def test_reclaim_is_keyed_by_path_and_keeps_the_graph500_ladder(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            work = Path(raw)
            for name in ("s18", "gdc-snb-bi-sf1", "keep"):
                (work / "workspace" / name).mkdir(parents=True)
                (work / "workspace" / name / "data").write_bytes(b"x")
            reclaim_rung_workspace(work, 18)
            reclaim_workspace(work, "gdc-snb-bi-sf1")
            self.assertEqual(sorted(p.name for p in (work / "workspace").iterdir()), ["keep"])
            for name in ("..", ".", "", "a/b", "../keep"):
                with self.assertRaises(HostRunError) as error:
                    reclaim_workspace(work, name)
                self.assertEqual(str(error.exception), "workspace_name_invalid")
            (work / "workspace" / "linked").symlink_to(work / "workspace" / "keep")
            with self.assertRaises(HostRunError):
                reclaim_workspace(work, "linked")
            self.assertTrue((work / "workspace" / "keep" / "data").is_file())


class CardRenderingTests(unittest.TestCase):
    def card(self, **changes: Any) -> dict[str, Any]:
        card: dict[str, Any] = {
            "schema": "graphforge-gdc-scorecard-card/1",
            "suite_id": "graphalytics",
            "certification": False,
            "graphforge": {"version": "0.6.0", "commit": COMMIT},
            "dataset": {"rung_id": "cit-Patents", "label": "cit-Patents"},
            "fair_use_label": "These are not LDBC Benchmark Results.",
            "variance_line": "Analyst verbs stand in for the reference algorithms.",
            "hardware": {
                "label": "OVHC-AGENCY",
                "cores": 16,
                "memory_bytes": 125 * 1024**3 + 7,
                "storage_medium": "NVMe",
                "filesystem": "ext4",
                "os": "Ubuntu 26.04",
            },
            "core_profile": "16-core",
            "graph": {
                "nodes": 3774768,
                "edges": 16518947,
                "published": {"nodes": 3774768, "edges": 16518948},
                "published_snapshot": None,
            },
            "load": {"wall_seconds": 61.25, "conversion_wall_seconds": 20.0},
            "on_disk_bytes": 3 * 1024**3,
            "coverage": {
                "supported": 4,
                "total": 6,
                "refused": [
                    {"query_id": "pr", "cause": "fixed_iteration_pagerank_not_exposed"},
                    {"query_id": "cdlp", "cause": "synchronous_cdlp_not_exposed"},
                ],
            },
            "throughput": None,
            "latency": None,
            "graphalytics": {
                "tl_seconds": 61.25,
                "makespan_not_measured": MAKESPAN_NOT_MEASURED,
                "algorithms": [
                    {
                        "algorithm": "bfs",
                        "tp_seconds": 2.0,
                        "runs": 3,
                        "evps": 10146857.5,
                        "makespan_seconds": None,
                    }
                ],
            },
            "peak_rss": {"load_bytes": 2 * 1024**3, "query_bytes": 3 * 1024**3},
            "correctness": {
                "status": "passed",
                "matched": 4,
                "checked": 4,
                "reference_source": "the archive's reference outputs",
                "reference_note": None,
            },
            "next_rung": {
                "label": "datagen-7_5-fb",
                "outcome": "not_admitted",
                "cause": "work_root_capacity_refused",
            },
            "variances": [
                {"kind": "discrepancy", "subject": "cit-Patents", "text": "One self-loop removed."}
            ],
            "attribution": (
                "LDBC Graphalytics (https://ldbcouncil.org/benchmarks/graphalytics/), CC-BY 4.0."
            ),
            "metric_sources": dict(CARD_METRIC_SOURCES),
            "evidence": {"graphalytics-cit-Patents-result.json": "0" * 64},
        }
        card.update(changes)
        return card

    def test_graphalytics_reports_tl_tp_makespan_and_evps_instead_of_latency(self) -> None:
        validator = Draft202012Validator(
            json.loads((ROOT / "schemas/gdc-scorecard-card.json").read_text())
        )
        card = self.card()
        self.assertEqual(list(validator.iter_errors(card)), [])
        text = render_card(card)
        self.assertIn(
            "Hardware:     OVHC-AGENCY — 16 cores, 125 GiB, NVMe ext4, Ubuntu 26.04; "
            "16-core profile\n",
            text,
        )
        self.assertIn(
            "Graph:        3,774,768 nodes / 16,518,947 edges loaded (LDBC published: 3,774,768 / "
            "16,518,948; reconciled to the pinned archive's records, see variances)\n",
            text,
        )
        self.assertIn("Tp:           bfs 2.0 s (mean of 3 driver-clock runs)\n", text)
        self.assertIn(f"Makespan:     not measured ({MAKESPAN_NOT_MEASURED})\n", text)
        self.assertIn("EVPS:         bfs 1.01e+07\n", text)
        self.assertNotIn("Latency:", text)
        self.assertIn(
            "Coverage:     4/6 algorithms; refused: pr (fixed_iteration_pagerank_not_exposed); "
            "cdlp (synchronous_cdlp_not_exposed)\n",
            text,
        )
        self.assertIn(
            "Next rung:    datagen-7_5-fb — not admitted (work_root_capacity_refused)\n", text
        )
        self.assertIn("  - discrepancy (cit-Patents): One self-loop removed.\n", text)
        # The schema keeps Graphalytics' slot and refuses latency on its card.
        latency = {"p50_ns": 1, "p95_ns": 2, "samples": 1}
        self.assertNotEqual(list(validator.iter_errors(self.card(latency=latency))), [])

    def test_a_card_claiming_another_authority_or_no_label_is_refused(self) -> None:
        sources = {**CARD_METRIC_SOURCES, "latency": "benchexec"}
        with self.assertRaises(GdcMeasurementBoundaryError) as error:
            render_card(self.card(metric_sources=sources))
        self.assertEqual(error.exception.cause, "misattributed_authority")
        with self.assertRaises(CardError):
            render_card(self.card(fair_use_label="LDBC results"))

    def test_card_shows_the_unfinished_query_on_the_failed_rung_line(self) -> None:
        in_flight = {"query_id": "BI9", "binding_id": "line-18", "phase": "run-2"}
        card = self.card(
            next_rung={
                "label": "datagen-7_5-fb",
                "outcome": "typed_failure",
                "cause": "rung_wall_exceeded",
                "in_flight": in_flight,
            }
        )
        validator = Draft202012Validator(
            json.loads((ROOT / "schemas/gdc-scorecard-card.json").read_text())
        )
        self.assertEqual(list(validator.iter_errors(card)), [])
        self.assertIn(
            "Next rung:    datagen-7_5-fb — typed failure (rung_wall_exceeded); "
            "in flight: BI9/line-18 (run-2)\n",
            render_card(card),
        )


if __name__ == "__main__":
    unittest.main()
