"""Stopping outcomes and native task diagnostics from retained benchmark traces."""

from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
from statistics import median
import tarfile

from .style import POLICY_COLORS, save_plot
from .inputs import PublicationInputs


def stopping_counts(plans: dict, calls: list[dict], limit: int) -> dict:
    """Check logical call coverage and distinguish final outputs from merge calls."""
    expected = set()
    for identifier, plan in plans.items():
        expected.update(
            f"{identifier}/chunk:{index}" for index in range(plan["chunk_count"])
        )
        expected.update(f"{identifier}/{node['node_id']}" for node in plan["nodes"])

    indexed = {call["call_id"]: call for call in calls}
    if len(indexed) != len(calls) or set(indexed) != expected:
        raise ValueError("Stopping analysis requires every logical call exactly once")

    counts = Counter()
    for call in calls:
        statistics = call["statistics"]
        generated = statistics["generated_tokens"]
        eos, capped = statistics["eos_reached"], statistics["hit_token_cap"]
        if (
            type(generated) is not int
            or not 0 < generated <= limit
            or type(eos) is not bool
            or type(capped) is not bool
            or capped != (not eos and generated == limit)
        ):
            raise ValueError("Stopping flags disagree with the generated-token budget")

        stage = call["node_id"].split(":")[0]
        counts[stage + "_calls"] += 1
        counts[stage + "_cap_hits"] += capped

    final = [
        indexed[f"{identifier}/{plan['final_node_id']}"]["statistics"]
        for identifier, plan in plans.items()
    ]
    return dict(
        documents=len(final),
        final_cap_hits=sum(call["hit_token_cap"] for call in final),
        final_eos=sum(call["eos_reached"] for call in final),
        final_generated_tokens_median=median(
            call["generated_tokens"] for call in final
        ),
        chunk_calls=counts["chunk_calls"],
        chunk_cap_hits=counts["chunk_cap_hits"],
        merge_calls=counts["merge_calls"],
        merge_cap_hits=counts["merge_cap_hits"],
    )


def batch_boundaries(artifacts: dict, width: int, admission: int) -> dict:
    """Match observed chunk batches to FIFO windows and classify partial endings."""
    plans = artifacts["plans.json"]
    assignments = artifacts["assignments.json"]["assignments"]
    ownership = {row["document_id"]: row["partition_id"] for row in assignments}
    documents = defaultdict(list)
    for document in artifacts["input-manifest.json"]["documents"]:
        identifier = document["document_id"]
        documents[ownership[identifier]].append(identifier)

    batches = defaultdict(list)
    for call in artifacts["calls"]:
        if call["node_id"].startswith("chunk:"):
            batches[call["task"]["partition_id"], call["batch_id"]].append(call)

    observed = defaultdict(list)
    for (partition, _), calls in batches.items():
        ordered = sorted(calls, key=lambda call: call["dispatch_ns"])
        observed[partition].append(ordered)

    counts = Counter()
    for partition, identifiers in documents.items():
        actual = sorted(observed[partition], key=lambda calls: calls[0]["dispatch_ns"])
        expected = []
        for start in range(0, len(identifiers), admission):
            window = identifiers[start : start + admission]
            chunks = [
                f"{identifier}/chunk:{index}"
                for identifier in window
                for index in range(plans[identifier]["chunk_count"])
            ]
            for offset in range(0, len(chunks), width):
                members = chunks[offset : offset + width]
                expected.append(members)
                counts["physical_batches"] += 1
                if len(members) < width:
                    boundary = (
                        "partition_end"
                        if start + admission >= len(identifiers)
                        else "window_end"
                    )
                    counts[boundary] += 1

        if [[call["call_id"] for call in batch] for batch in actual] != expected:
            raise ValueError(
                "Observed chunk batches differ from the saved FIFO windows"
            )

    if set(observed) != set(documents):
        raise ValueError("Chunk batches and document partitions differ")

    return {
        key: counts[key] for key in ("physical_batches", "window_end", "partition_end")
    }


def native_tasks(metrics: dict) -> list[dict]:
    """Place native task bounds on their common driver clock, excluding startup."""
    tasks = metrics["document_tasks"]
    start = min(task["launch_time_ms"] for task in tasks)
    records = []
    for task in tasks:
        if (
            task["task"]["attempt_number"] != 0
            or task["finish_time_ms"] < task["launch_time_ms"]
        ):
            raise ValueError(
                "Native timelines require successful, nonnegative task spans"
            )

        records.append(
            dict(
                partition=task["partition_id"],
                host=task["task"]["host"],
                start_seconds=(task["launch_time_ms"] - start) / 1000,
                finish_seconds=(task["finish_time_ms"] - start) / 1000,
            )
        )

    if len({task["partition"] for task in records}) != len(records):
        raise ValueError("Native timeline contains duplicate partition tasks")

    return sorted(records, key=lambda task: (task["host"], task["start_seconds"]))


class DiagnosticAssets:
    """Publish offline diagnostics without changing any retained campaign record."""

    def __init__(self, root: Path, output: Path):
        self.root = root
        self.output = output

    def read_campaign(self, campaign: str, runs: list[dict]) -> dict:
        """Read checked artifact members in one archive pass, retaining completed calls."""
        path = self.root / f"evidence/full-study/{campaign}.tar.gz"
        checksum = Path(str(path) + ".sha256").read_text().strip()
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != checksum:
                raise ValueError("Diagnostic input archive checksum differs")

        selected = {run["run_id"]: {} for run in runs}
        timeline_ids = {
            run["run_id"]
            for run in runs
            if run["profile"] == "high"
            and run["gpu_workers"] == 3
            and run["partitions"] == 12
            and run["chunk_width"] == 1
        }
        artifact_names = {
            "plans.json",
            "assignments.json",
            "input-manifest.json",
            "resolved-config.json",
        }
        with tarfile.open(path, "r|gz") as archive:
            for member in archive:
                parts = member.name.split("/")
                if (
                    len(parts) < 6
                    or parts[:2] != ["results", "attempts"]
                    or parts[2] not in selected
                    or parts[3:5] != ["attempt-0001", "result"]
                    or not member.isfile()
                ):
                    continue

                artifacts = selected[parts[2]]
                if len(parts) == 6 and (
                    parts[-1] in artifact_names
                    or (parts[-1] == "metrics.json" and parts[2] in timeline_ids)
                ):
                    artifacts[parts[-1]] = json.load(archive.extractfile(member))
                elif parts[5] == "raw" and member.name.endswith(".jsonl"):
                    calls = artifacts.setdefault("calls", [])
                    for line in archive.extractfile(member):
                        event = json.loads(line)
                        if event.get("event") == "call_completed":
                            calls.append(event)

        for identifier, artifacts in selected.items():
            required = artifact_names | {"calls"}
            if identifier in timeline_ids:
                required.add("metrics.json")
            missing = required - artifacts.keys()
            if missing:
                raise ValueError(
                    f"Missing diagnostic artifacts for {identifier}: {sorted(missing)}"
                )

        return selected

    def table(self, name: str, header: list[str], rows: list[list[str]]) -> None:
        lines = [r"\begin{tabular}{l" + "r" * (len(header) - 1) + "}", r"\toprule"]
        lines.append(" & ".join(header) + r" \\")
        lines.append(r"\midrule")
        lines.extend(" & ".join(row) + r" \\" for row in rows)
        lines.extend([r"\bottomrule", r"\end{tabular}"])
        (self.output / "tables" / (name + ".tex")).write_text("\n".join(lines) + "\n")

    def timeline_figure(self, timelines: list[dict]) -> None:
        import matplotlib.pyplot as plt

        figure, axes = plt.subplots(
            3, 2, figsize=(7.5, 5.7), sharex=True, layout="constrained"
        )
        maximum = max(
            task["finish_seconds"] for run in timelines for task in run["tasks"]
        )
        for run in timelines:
            column = 0 if run["policy"] == "equal_count" else 1
            axis = axes[run["repetition"] - 1, column]
            hosts = sorted({task["host"] for task in run["tasks"]})
            for task in run["tasks"]:
                y = hosts.index(task["host"])
                duration = task["finish_seconds"] - task["start_seconds"]
                axis.barh(
                    y,
                    duration,
                    left=task["start_seconds"],
                    height=0.65,
                    color=POLICY_COLORS[run["policy"]],
                    edgecolor="white",
                    linewidth=0.7,
                )
                axis.text(
                    task["start_seconds"] + duration / 2,
                    y,
                    str(task["partition"]),
                    ha="center",
                    va="center",
                    fontsize=7.5,
                    color="white",
                )

            axis.set(
                title=f"{'A' if column == 0 else 'B'}, R{run['repetition']}",
                yticks=range(len(hosts)),
                yticklabels=[host.replace("ecetesla", "W") for host in hosts],
                xlim=(0, maximum + 8),
            )
            axis.grid(axis="y", visible=False)

        for axis in axes[-1]:
            axis.set_xlabel("Seconds since first document-task launch")
        save_plot(figure, self.output, "native-task-timelines")

    def load_raw_diagnostics(self) -> tuple[list[dict], list[dict], set[int]]:
        """Join trace counts to accepted runs and retain every repetition."""
        study = json.loads((self.root / "evidence/full-study/study.json").read_text())
        observations, timelines = [], []
        seeds = set()
        for campaign in ("principal", "natural"):
            runs = [run for run in study["observations"] if run["campaign"] == campaign]
            artifacts = self.read_campaign(campaign, runs)
            for run in runs:
                saved = artifacts[run["run_id"]]
                config = saved["resolved-config.json"]
                seeds.add(config["execution"]["seed"])
                stopping = stopping_counts(
                    saved["plans.json"],
                    saved["calls"],
                    config["generation"]["max_new_tokens"],
                )
                batches = batch_boundaries(
                    saved,
                    run["chunk_width"],
                    config["batching"]["max_inflight_documents"],
                )
                if (
                    stopping["chunk_calls"] != run["chunk_calls"]
                    or stopping["merge_calls"] != run["merge_calls"]
                    or batches["physical_batches"] != run["physical_chunk_batches"]
                ):
                    raise ValueError(
                        "Diagnostic counts differ from retained run observations"
                    )

                observation = {
                    key: run[key]
                    for key in (
                        "campaign_id",
                        "run_id",
                        "profile",
                        "policy",
                        "gpu_workers",
                        "partitions",
                        "chunk_width",
                        "repetition",
                    )
                }
                observation["source_archive"] = f"evidence/full-study/{campaign}.tar.gz"
                observation["result_member"] = (
                    f"results/attempts/{run['run_id']}/attempt-0001/result"
                )
                observations.append(
                    dict(**observation, **stopping, partial_batches=batches)
                )
                if "metrics.json" in saved:
                    timelines.append(
                        dict(**observation, tasks=native_tasks(saved["metrics.json"]))
                    )

        condition_counts = defaultdict(set)
        for run in observations:
            condition = run["campaign_id"], run["run_id"][5:]
            condition_counts[condition].add(
                tuple(
                    run[field]
                    for field in ("final_cap_hits", "chunk_cap_hits", "merge_cap_hits")
                )
            )
        if any(len(counts) != 1 for counts in condition_counts.values()):
            raise ValueError(
                "Stopping counts vary within a condition; revise the repeated-output interpretation"
            )

        return observations, timelines, seeds

    def load_diagnostics(self) -> tuple[list[dict], list[dict], set[int]]:
        """Load checked derived counts and task bounds without opening raw bundles."""
        inputs = PublicationInputs(self.root)
        diagnostics = inputs.diagnostics
        observations = diagnostics["observations"]
        timelines = diagnostics["timelines"]
        study = json.loads((self.root / "evidence/full-study/study.json").read_text())
        expected = {
            (run["campaign_id"], run["run_id"]): run
            for run in study["observations"]
        }
        actual = [(run["campaign_id"], run["run_id"]) for run in observations]
        if len(actual) != len(expected) or set(actual) != set(expected):
            raise ValueError("Compact diagnostics omit or duplicate accepted runs")

        for run in observations:
            retained = expected[run["campaign_id"], run["run_id"]]
            if (
                run["chunk_calls"] != retained["chunk_calls"]
                or run["merge_calls"] != retained["merge_calls"]
                or run["partial_batches"]["physical_batches"]
                != retained["physical_chunk_batches"]
            ):
                raise ValueError("Compact diagnostic counts differ from retained runs")

        timeline_ids = {
            key for key, run in expected.items()
            if run["profile"] == "high"
            and run["gpu_workers"] == 3
            and run["partitions"] == 12
            and run["chunk_width"] == 1
        }
        if (
            len(timelines) != len(timeline_ids)
            or {(run["campaign_id"], run["run_id"]) for run in timelines} != timeline_ids
        ):
            raise ValueError("Compact native timelines have an incomplete run selection")

        for run in timelines:
            tasks = run["tasks"]
            if (
                len(tasks) != 12
                or {task["partition"] for task in tasks} != set(range(12))
                or any(
                    not 0 <= task["start_seconds"] <= task["finish_seconds"]
                    for task in tasks
                )
            ):
                raise ValueError("Compact native timeline contains invalid task bounds")

        return observations, timelines, set(diagnostics["seeds"])

    def render(self) -> None:
        observations, timelines, seeds = self.load_diagnostics()
        scalar = [
            next(
                run
                for run in observations
                if run["profile"] == profile
                and run["policy"] == "equal_count"
                and run["gpu_workers"] == 3
                and run["partitions"] == 12
                and run["chunk_width"] == 1
                and run["repetition"] == 1
            )
            for profile in ("low", "moderate", "high", "natural")
        ]
        cap_rows = [
            [
                run["profile"].capitalize(),
                f"{run['final_cap_hits']}/{run['documents']}",
                f"{100 * run['final_cap_hits'] / run['documents']:.1f}",
                f"{run['chunk_cap_hits']}/{run['chunk_calls']}",
                f"{run['merge_cap_hits']}/{run['merge_calls']}",
            ]
            for run in scalar
        ]
        self.table(
            "stopping",
            ["Workload", "Final", "Final (\\%)", "Chunk cap", "Merge cap"],
            cap_rows,
        )
        partial = [
            run
            for run in observations
            if run["chunk_width"] == 4 and run["repetition"] == 1
        ]
        profile_order = {
            name: index for index, name in enumerate(("low", "high", "natural"))
        }
        partial.sort(key=lambda run: (profile_order[run["profile"]], run["policy"]))
        boundary_rows = [
            [
                run["profile"].capitalize()
                + (" A" if run["policy"] == "equal_count" else " B"),
                *[
                    str(run["partial_batches"][key])
                    for key in ("physical_batches", "window_end", "partition_end")
                ],
            ]
            for run in partial
        ]
        self.table(
            "partial-batches",
            ["Condition", "All batches", "Window end", "Partition end"],
            boundary_rows,
        )
        self.timeline_figure(timelines)

        claims_path = self.output / "data/claim_sources.json"
        claims = json.loads(claims_path.read_text())
        claims["E16"] = [
            {key: run[key] for key in ("campaign_id", "run_id")} for run in observations
        ]
        claims["E17"] = [
            {key: run[key] for key in ("campaign_id", "run_id")}
            for run in timelines + partial
        ]
        claims_path.write_text(json.dumps(claims, indent=2) + "\n")
        payload = dict(
            selection="Stopping and batch membership checked in all 84 main runs. The stopping table selects R1 scalar A at p=3, K=12 for each profile. Timelines show all three high-profile scalar A/B repetitions at p=3, K=12. Partial-batch table selects R1 width-four conditions.",
            placement_seeds=sorted(seeds),
            observations=observations,
            timelines=timelines,
            stopping_table=[
                ["Workload", "Final / 48", "Final cap %", "Chunk cap", "Merge cap"],
                *cap_rows,
            ],
            partial_batch_table=[
                ["Condition", "All batches", "Window end", "Partition end"],
                *boundary_rows,
            ],
            source_archives={
                campaign: f"evidence/full-study/{campaign}.tar.gz"
                for campaign in ("principal", "natural")
            },
        )
        (self.output / "data/diagnostics_data.json").write_text(
            json.dumps(payload, indent=2) + "\n"
        )
