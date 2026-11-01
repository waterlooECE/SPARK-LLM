"""Slides figures and data for the paper and presentation."""

import hashlib
import json
from pathlib import Path
from statistics import median
import tarfile

MAIN_ID = "fc9c2feb908d5e168fa8"
NATURAL_ID = "d92d0913946d2312cb8e"
EXECUTION_ID = "2cae44c5ac95a36f61c0"
POLICIES = ("equal_count", "token_balanced")


class SlideData:
    """Generate slides publication assets from retained local evidence."""

    def __init__(self, root: Path, output: Path):
        self.root = root
        self.report = output
        self.data = output / "data"

    def load(self, path):
        return json.loads((self.root / path).read_text())

    def sha256(self, path):
        with path.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()

    def references(self, rows):
        return [
            {"campaign_id": row["campaign_id"], "run_id": row["run_id"]} for row in rows
        ]

    def render(self):
        study = self.load("evidence/full-study/study.json")
        checked = self.load("docs/report/data/completed-study.json")

        assert study["observations"] == checked["observations"]

        assert len(study["observations"]) == 84

        rows = study["observations"]
        charts = {}

        def select(profile, policy, workers=3, partitions=12, width=1):
            found = [
                row
                for row in rows
                if row["profile"] == profile
                and row["policy"] == policy
                and (row["gpu_workers"] == workers)
                and (row["partitions"] == partitions)
                and (row["chunk_width"] == width)
            ]
            found.sort(key=lambda row: row["repetition"])

            assert [row["repetition"] for row in found] == [1, 2, 3]

            return found

        def add(
            identifier,
            title,
            categories,
            series,
            included,
            formula,
            units,
            evidence="complete",
        ):
            charts[identifier] = dict(
                title=title,
                categories=categories,
                series=series,
                source_runs=self.references(included),
                formula=formula,
                units=units,
                evidence_status=evidence,
            )

        with tarfile.open(
            self.root / "evidence/full-study/principal.tar.gz"
        ) as archive:
            plan = json.load(archive.extractfile("results/plan.json"))
            condition = next(
                (c for c in plan["conditions"] if c["id"] == "high-a-p3-b1")
            )
            member = "results/" + condition["assignments"]
            assignment = json.load(archive.extractfile(member))
            tokens, counts = ([0] * 12, [0] * 12)

            for document in assignment["assignments"]:
                partition = document["partition_id"]
                tokens[partition] += document["source_token_count"]
                counts[partition] += 1

            assert set(counts) == {4}

            add(
                "C01",
                "Equal counts leave unequal source volume",
                [str(i + 1) for i in range(12)],
                [{"name": "Source tokens", "values": [n / 1000 for n in tokens]}],
                [],
                "Sum frozen source_token_count by partition, divided by 1000",
                "thousand source tokens",
            )
            charts["C01"]["original_source"] = dict(
                archive="evidence/full-study/principal.tar.gz",
                member=member,
                kind="frozen source-derived assignment, not runtime measurements",
            )

        a, b = [select("high", policy) for policy in POLICIES]
        add(
            "C02",
            "High-variability scalar complete-job time",
            ["R1", "R2", "R3"],
            [
                {
                    "name": name,
                    "values": [row["complete_job_seconds"] for row in values],
                }
                for name, values in (("A: equal count", a), ("B: token balanced", b))
            ],
            a + b,
            "Raw complete_job_seconds, no aggregation",
            "seconds",
        )
        levels = [
            (profile, workers)
            for profile in ("low", "moderate", "high")
            for workers in (1, 2, 3)
        ]
        series, included = ([], [])

        for repetition in range(3):
            values = []

            for profile, workers in levels:
                a, b = [select(profile, policy, workers) for policy in POLICIES]
                values.append(
                    (
                        a[repetition]["complete_job_seconds"]
                        - b[repetition]["complete_job_seconds"]
                    )
                    / a[repetition]["complete_job_seconds"]
                )

                if repetition == 0:
                    included.extend(a + b)

            series.append({"name": f"R{repetition + 1}", "values": values})

        add(
            "C03",
            "Paired scalar policy effects",
            [f"{('Mod' if p == 'moderate' else p.title())}/{w}" for p, w in levels],
            series,
            included,
            "(T_A - T_B) / T_A within the same repetition",
            "fraction, displayed as percent",
        )
        a, b = [select("high", policy) for policy in POLICIES]
        add(
            "C04",
            "Native final-worker-only interval",
            ["R1", "R2", "R3"],
            [
                {
                    "name": label,
                    "values": [r["final_worker_only_seconds"] for r in values],
                }
                for label, values in (("A: equal count", a), ("B: token balanced", b))
            ],
            a + b,
            "Last native worker finish minus second-last finish",
            "seconds",
        )
        cells = [(policy, k) for k in (3, 12) for policy in POLICIES]
        included = [
            r for policy, k in cells for r in select("high", policy, partitions=k)
        ]
        add(
            "C05",
            "Partition-count control",
            [f"{letter}, K={k}" for k in (3, 12) for letter in ("A", "B")],
            [
                {
                    "name": f"R{rep + 1}",
                    "values": [
                        select("high", policy, partitions=k)[rep][
                            "complete_job_seconds"
                        ]
                        for policy, k in cells
                    ],
                }
                for rep in range(3)
            ],
            included,
            "Raw complete_job_seconds for both policies and K values",
            "seconds",
        )

        for index, profile in enumerate(("low", "moderate", "high"), 6):
            series, included = ([], [])

            for policy, letter in zip(POLICIES, ("A", "B")):
                one = select(profile, policy, workers=1)
                repetitions = []

                for rep in range(3):
                    values = []

                    for workers in (1, 2, 3):
                        current = select(profile, policy, workers)
                        values.append(
                            one[rep]["complete_job_seconds"]
                            / current[rep]["complete_job_seconds"]
                        )
                        included.append(current[rep])

                    repetitions.append(values)
                    series.append(
                        {
                            "name": f"{letter} R{rep + 1}",
                            "values": values,
                            "kind": "repetition",
                            "policy": policy,
                        }
                    )

                series.append(
                    {
                        "name": f"{letter} median",
                        "values": [median(v) for v in zip(*repetitions)],
                        "kind": "median",
                        "policy": policy,
                    }
                )

            series.append(
                {"name": "Linear reference", "values": [1, 2, 3], "kind": "reference"}
            )
            add(
                f"C{index:02d}",
                profile.title(),
                ["1", "2", "3"],
                series,
                included,
                "T_1 / T_p for same policy/profile/repetition; line is median of paired ratios",
                "speedup",
            )

        for index, profile in enumerate(("low", "high", "natural"), 9):
            series, included = ([], [])

            for policy, letter in zip(POLICIES, ("A", "B")):
                repetitions = []

                for rep in range(3):
                    values = [
                        select(profile, policy, width=width)[rep][
                            "complete_job_seconds"
                        ]
                        for width in (1, 4)
                    ]
                    repetitions.append(values)
                    series.append(
                        {
                            "name": f"{letter} R{rep + 1}",
                            "values": values,
                            "kind": "repetition",
                            "policy": policy,
                        }
                    )
                    included.extend(
                        (select(profile, policy, width=width)[rep] for width in (1, 4))
                    )

                series.append(
                    {
                        "name": f"{letter} median",
                        "values": [median(v) for v in zip(*repetitions)],
                        "kind": "median",
                        "policy": policy,
                    }
                )

            add(
                f"C{index:02d}",
                profile.title(),
                ["1", "4"],
                series,
                included,
                "Raw times with median lines across three repetitions",
                "seconds",
            )

        for identifier, profile in (
            ("C12", "low"),
            ("C13", "high"),
            ("C17", "natural"),
        ):
            series, included = ([], [])

            for rep in range(3):
                values = []

                for width in (1, 4):
                    a, b = [select(profile, policy, width=width) for policy in POLICIES]
                    values.append(
                        (
                            a[rep]["complete_job_seconds"]
                            - b[rep]["complete_job_seconds"]
                        )
                        / a[rep]["complete_job_seconds"]
                    )
                    included.extend([a[rep], b[rep]])

                series.append({"name": f"R{rep + 1}", "values": values})

            add(
                identifier,
                profile.title(),
                ["Width 1", "Width 4"],
                series,
                included,
                "(T_A - T_B) / T_A within repetition and width; lines pair the contrasts",
                "fraction, displayed as percent",
            )

        batches = [
            select(profile, policy, width=4)
            for profile in ("low", "high", "natural")
            for policy in POLICIES
        ]
        names = [
            f"{profile.title()} {letter}"
            for profile in ("low", "high", "natural")
            for letter in ("A", "B")
        ]
        all_batch_runs = [r for group in batches for r in group]

        for identifier, field, title, divisor, units in (
            (
                "C14",
                "mean_chunk_batch_width",
                "Realized chunk width",
                1,
                "requests per physical batch",
            ),
            (
                "C18",
                "padding_input_slot_percent",
                "Input padding",
                100,
                "fraction of padded input slots",
            ),
            (
                "C19",
                "inactive_generation_slot_percent",
                "Inactive slots after EOS",
                100,
                "fraction of generated tensor slots",
            ),
        ):
            add(
                identifier,
                title,
                names,
                [
                    {
                        "name": title,
                        "values": [
                            median((r[field] for r in group)) / divisor
                            for group in batches
                        ],
                    }
                ],
                all_batch_runs,
                f"Median of retained {field}; divide by {divisor} for display",
                units,
            )

        changes = []

        for profile in ("low", "high", "natural"):
            campaign = "natural" if profile == "natural" else "principal"

            for policy, letter in zip(POLICIES, ("A", "B")):
                one, four = [select(profile, policy, width=width) for width in (1, 4)]
                pairs = [
                    next(
                        (
                            p
                            for p in study["quality"][campaign]["comparisons"]
                            if p["baseline_run"] == one[rep]["run_id"]
                            and p["candidate_run"] == four[rep]["run_id"]
                        )
                    )
                    for rep in range(3)
                ]

                assert len({p["changed_documents"] for p in pairs}) == 1

                changes.append(
                    dict(
                        profile=profile,
                        policy=letter,
                        changed=pairs[0]["changed_documents"],
                        rouge={
                            m: pairs[0]["f1_differences"][m]["mean"]
                            for m in ("rouge1", "rouge2", "rougeL")
                        },
                        source_runs=self.references(one + four),
                    )
                )

        included = [
            r
            for profile in ("low", "high", "natural")
            for policy in POLICIES
            for width in (1, 4)
            for r in select(profile, policy, width=width)
        ]
        add(
            "C15",
            "Changed final summaries",
            names,
            [{"name": "Changed / 48", "values": [c["changed"] for c in changes]}],
            included,
            "Count changed final texts in matched width-one/four comparisons; identical repetitions collapsed",
            "reports out of 48",
        )
        add(
            "C20",
            "Reference-overlap differences",
            names,
            [
                {
                    "name": metric.replace("rouge", "ROUGE-"),
                    "values": [c["rouge"][metric] for c in changes],
                }
                for metric in ("rouge1", "rouge2", "rougeL")
            ],
            included,
            "Document-macro F1 at width four minus width one; one text-set contrast per condition",
            "F1 units, 0–1 scale",
        )
        execution = self.load("evidence/execution-policy/stage-diagnostics.json")
        execution_rows = execution["observations"]

        for row in execution_rows:
            row["campaign_id"] = EXECUTION_ID

        doc = sorted(
            [r for r in execution_rows if r["mode"] == "document_owned"],
            key=lambda r: r["repetition"],
        )
        chunks = sorted(
            [r for r in execution_rows if r["mode"] == "independent_chunks"],
            key=lambda r: r["repetition"],
        )
        add(
            "C16",
            "Independent-chunk policy time saving",
            ["R1", "R2", "R3"],
            [
                {
                    "name": "Independent-chunk saving",
                    "values": [
                        (a["complete_job_seconds"] - b["complete_job_seconds"])
                        / a["complete_job_seconds"]
                        for a, b in zip(doc, chunks)
                    ],
                }
            ],
            execution_rows,
            "(T_document_owned - T_independent_chunks) / T_document_owned within repetition",
            "fraction, displayed as percent",
        )
        add(
            "C22",
            "Independent execution stage spans",
            ["R1", "R2", "R3"],
            [
                {
                    "name": phase.title(),
                    "values": [
                        r["phases"][phase]["native_span_seconds"] for r in chunks
                    ],
                }
                for phase in ("chunks", "merges")
            ],
            chunks,
            "Driver-observed native stage launch/finish span per phase; do not sum tail intervals",
            "seconds",
        )
        selected = [
            select(profile, policy)
            for profile in ("low", "moderate", "high")
            for policy in POLICIES
        ]
        add(
            "C21",
            "Three-GPU allocated-time efficiency",
            [
                f"{p.title()} {letter}"
                for p in ("low", "moderate", "high")
                for letter in ("A", "B")
            ],
            [
                {
                    "name": f"R{rep + 1}",
                    "values": [
                        group[rep]["documents_per_allocated_gpu_hour"]
                        for group in selected
                    ],
                }
                for rep in range(3)
            ],
            [r for group in selected for r in group],
            "3600 * 48 / (3 * complete_job_seconds), calculated per run",
            "reports per allocated GPU-hour",
        )
        scalar_table = []

        for profile, workers in levels:
            a, b = [select(profile, policy, workers) for policy in POLICIES]
            scalar_table.append(
                [
                    profile.title(),
                    str(workers),
                    f"{median((r['complete_job_seconds'] for r in a)):.1f}",
                    f"{median((r['complete_job_seconds'] for r in b)):.1f}",
                    f"{min(((x['complete_job_seconds'] - y['complete_job_seconds']) / x['complete_job_seconds'] * 100 for x, y in zip(a, b))):+.2f} to {max(((x['complete_job_seconds'] - y['complete_job_seconds']) / x['complete_job_seconds'] * 100 for x, y in zip(a, b))):+.2f}",
                ]
            )

        scalar_quality = [
            [
                p.title(),
                *(
                    f"{select(p, POLICIES[0])[0][field]:.5f}"
                    for field in ("rouge1_f1", "rouge2_f1", "rouge_l_f1")
                ),
            ]
            for p in ("low", "moderate", "high", "natural")
        ]
        variation = []

        for condition in ("high-a-p3-bhigh", "natural-a-p3-b1", "natural-a-p3-bhigh"):
            values = sorted(
                [r for r in rows if r["condition_id"] == condition],
                key=lambda r: r["repetition"],
            )
            variation.append(
                [
                    condition,
                    *(f"{r['complete_job_seconds']:.2f}" for r in values),
                    f"{100 * (max((r['complete_job_seconds'] for r in values)) - min((r['complete_job_seconds'] for r in values))) / median((r['complete_job_seconds'] for r in values)):.2f}%",
                ]
            )

        stage_table = [
            [
                str(a["repetition"]),
                f"{a['complete_job_seconds']:.2f}",
                f"{b['complete_job_seconds']:.2f}",
                f"{a['complete_job_seconds'] - b['complete_job_seconds']:+.2f}",
            ]
            for a, b in zip(doc, chunks)
        ]
        tables = dict(
            scalar_runtime=scalar_table,
            scalar_quality=scalar_quality,
            variation=variation,
            execution_pairs=stage_table,
            quality_changes=[
                [
                    f"{r['profile'].title()} {r['policy']}",
                    r["changed"],
                    *(f"{r['rouge'][m]:+.5f}" for m in ("rouge1", "rouge2", "rougeL")),
                ]
                for r in changes
            ],
        )
        payload = dict(
            charts=charts,
            tables=tables,
            source_sha256={
                p: self.sha256(self.root / p)
                for p in (
                    "evidence/full-study/study.json",
                    "docs/report/data/completed-study.json",
                    "evidence/execution-policy/stage-diagnostics.json",
                )
            },
        )
        (self.data / "chart_data.json").write_text(json.dumps(payload, indent=2) + "\n")
        print(f"Prepared {len(charts)} native chart definitions and five data tables.")
