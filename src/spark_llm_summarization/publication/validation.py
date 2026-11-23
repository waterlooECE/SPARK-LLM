"""Check publication provenance and editable PowerPoint data against saved records."""

import csv
import hashlib
import json
from pathlib import Path
import posixpath
import re
import xml.etree.ElementTree as ET
from zipfile import ZipFile

from .workbooks import check_chart_workbook
from .chunk_sizes import checked_chunk_sizes
from .af import af_chart_data, summarize_af
from .nebula import checked_nebula, nebula_chart_data, nebula_slide_tables
from .nebula_1024 import checked_followup, followup_charts, followup_tables
from .nebula_quality import checked_quality_pilot
from .model_comparison import (
    CAMPAIGNS,
    checked_model_comparison,
    model_charts,
    model_table,
)
from .trace_analysis import checked_trace_analysis, trace_charts
from ..experiments.output_budget_analysis import checked_budget_comparison
from .input_shapes import (
    CONTRASTS,
    REPETITIONS,
    SHAPES,
    checked_input_shapes,
    input_shape_throughput,
)

NS = {
    "a": "http://schemas.openxmlformats.org/drawingml/2006/main",
    "c": "http://schemas.openxmlformats.org/drawingml/2006/chart",
    "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
}
CHART_FINDINGS = {
    **{f"T{number:02d}": ["E27"] for number in range(1, 9)},
    **{f"M{number:02d}": ["E26"] for number in range(1, 7)},
    "Q01": ["E24"],
    "Q02": ["E24"],
    "Q03": ["E24"],
    "Q07": ["E24"],
    "Q08": ["E24"],
    "B01": ["E22"],
    "B02": ["E22"],
    "B03": ["E22"],
    "F01": ["E20"],
    "F02": ["E20"],
    "F03": ["E20"],
    "F04": ["E20"],
    "F05": ["E21"],
    "F06": ["E21"],
    "F07": ["E20"],
    "C01": [],
    "C02": ["E02"],
    "C03": ["E02"],
    "C04": ["E04"],
    "C05": ["E05"],
    "C06": ["E03"],
    "C07": ["E03"],
    "C08": ["E03"],
    "C09": ["E06"],
    "C10": ["E06"],
    "C11": ["E06", "E08"],
    "C15": ["E09"],
    "C16": ["E11"],
    "C17": ["E08"],
    "C18": ["E07"],
    "C19": ["E07"],
    "C20": ["E09"],
    "C21": ["E03"],
    "C22": ["E11"],
    "C23": ["E15"],
    "C24": ["E15"],
    "C25": ["E15"],
    "S01": ["E12"],
    "S02": ["E13"],
    "N01": ["E06", "E08"],
    "N02": ["E06", "E08"],
    "N03": ["E07"],
    "N06": [],
    "N07": ["E09"],
    "N08": ["E09"],
    "N09": ["E09"],
    "H01": ["E18"],
    "H02": ["E18"],
    "I01": ["E19"],
    "I02": ["E19"],
}


def load_json(path: Path) -> dict:
    return json.loads(path.read_text())


def build_evidence_register(root: Path) -> dict:
    """Join authored charts and slide finding IDs to exact campaign/run records."""
    directory = root / "docs/presentation/data"
    data = load_json(directory / "chart-data.json")
    manifest = load_json(directory / "slide-manifest.json")
    claims = load_json(root / "docs/report/data/claim_sources.json")
    with (root / "docs/report/data/run_register.csv").open() as stream:
        runs = list(csv.DictReader(stream))

    indexed = {(run["campaign_id"], run["run_id"]): run for run in runs}
    if len(indexed) != 129:
        raise ValueError(
            "The publication register must cover 129 distinct accepted runs"
        )

    chunk_sizes = checked_chunk_sizes(root)
    claims["E18"] = [
        dict(campaign_id=chunk_sizes["campaign_id"], run_id=run["run_id"])
        for run in chunk_sizes["observations"]
    ]
    input_shapes = checked_input_shapes(root)
    claims["E19"] = [
        dict(campaign_id=input_shapes["campaign_id"], run_id=run["run_id"])
        for run in input_shapes["observations"]
    ]
    cohorts = (
        ("chunk-size-benchmark", chunk_sizes),
        ("input-shape-benchmark", input_shapes),
    )
    for name, cohort in cohorts:
        for run in cohort["observations"]:
            receipt = f"attempts/{run['run_id']}/attempt-0001/result"
            indexed[(cohort["campaign_id"], run["run_id"])] = dict(
                run,
                source_directory=f"evidence/{name}/original",
                timing_member=f"{receipt}/timing.json",
                config_member=f"{receipt}/resolved-config.json",
            )

    if len(indexed) != 165:
        raise ValueError("The evidence register must cover 165 distinct accepted runs")

    af = summarize_af(root)
    af_references = [
        dict(campaign_id=af["campaign_id"], run_id=run["run_id"])
        for run in af["observations"]
    ]
    claims.update(E20=af_references, E21=af_references)
    for run in af["observations"]:
        indexed[(af["campaign_id"], run["run_id"])] = dict(
            run,
            source_directory="evidence/af-natural",
            timing_member=f"{run['result']}/timing.json",
            config_member=run["config_member"],
        )

    nebula = checked_nebula(root)
    claims["E22"] = [
        dict(campaign_id=nebula["campaign_id"], run_id=run["run_id"])
        for run in nebula["observations"]
    ]
    for run in nebula["observations"]:
        indexed[(nebula["campaign_id"], run["run_id"])] = dict(
            run,
            source_directory="evidence/nebula-input-shape",
            receipt_pointer=f"receipts.json#/{run['run_id']}",
        )

    followup = checked_followup(root)
    claims["E24"] = [
        dict(campaign_id=followup["campaign_id"], run_id=run["run_id"])
        for run in followup["observations"]
    ]
    pilot = checked_quality_pilot(root)
    claims["E25"] = [
        dict(campaign_id=pilot["campaign_id"], run_id=run_id)
        for run_id in pilot["selection"]["run_ids"]
    ]
    for run in followup["observations"]:
        indexed[(followup["campaign_id"], run["run_id"])] = dict(
            run,
            source_directory="evidence/nebula-input-shape-1024",
            receipt_pointer=f"receipts.json#/{run['run_id']}",
        )

    budget = checked_budget_comparison(root)
    comparison = checked_model_comparison(root)
    claims["E26"] = [
        dict(campaign_id=CAMPAIGNS[run["model"]], run_id=run["run_id"])
        for run in comparison["runs"]
    ]
    claims["E27"] = list(claims["E26"])
    for run in comparison["runs"]:
        key = (CAMPAIGNS[run["model"]], run["run_id"])
        if key not in indexed:
            indexed[key] = dict(
                run,
                campaign_id=key[0],
                source_directory="evidence/nebula-model-comparison",
                receipt_pointer=f"comparison.json#/runs/{comparison['runs'].index(run)}",
            )

    claims["E23"] = [
        dict(campaign_id=run["campaign_id"], run_id=run["run_id"])
        for run in budget["observations"]
    ]
    for index, run in enumerate(budget["observations"]):
        indexed[(run["campaign_id"], run["run_id"])] = dict(
            campaign_id=run["campaign_id"],
            run_id=run["run_id"],
            purpose="calibration",
            model=run["model"],
            output_budget=run["output_budget"],
            condition=run["condition"],
            document_count=run["document_count"],
            final_call_counts=run["final_call_counts"],
            rouge_mean=run["rouge_mean"],
            work=run["work"],
            complete_job_seconds=run["complete_job_seconds"],
            source_directory="evidence/nebula-output-budget",
            receipt_pointer=f"comparison.json#/observations/{index}",
        )

    def expand(references):
        keys = dict.fromkeys((row["campaign_id"], row["run_id"]) for row in references)
        return [f"{campaign}/{run}" for campaign, run in keys]

    charts = {}
    slides = []
    for slide in manifest["slides"]:
        findings = set(slide.get("finding_ids", []))
        for identifier in slide["charts"]:
            chart = data["charts"][identifier]
            related = (
                ["E10"]
                if identifier.startswith("V")
                else CHART_FINDINGS[identifier[:3]]
            )
            if identifier in charts:
                raise ValueError(f"Chart has multiple owners: {identifier}")

            findings.update(related)
            charts[identifier] = {
                **chart,
                "slide_number": slide["number"],
                "report_finding_ids": related,
            }

        slides.append(
            {
                **slide,
                "report_finding_ids": sorted(findings),
                "supporting_runs": expand(
                    [row for finding in sorted(findings) for row in claims[finding]]
                    + [
                        row
                        for identifier in slide["charts"]
                        for row in charts[identifier]["source_runs"]
                    ]
                ),
            }
        )

    if set(charts) != set(data["charts"]):
        raise ValueError("Chart data include an unused or missing chart")

    return dict(
        runs={
            f"{campaign}/{run}": record for (campaign, run), record in indexed.items()
        },
        charts=charts,
        slides=slides,
        diagrams=manifest["diagrams"],
        table_values=data["tables"],
        source_sha256=data["source_sha256"],
        numeric_policy="Native chart/workbook values use 15 significant digits. This register retains calculation precision.",
    )


def _input_shape_slide_assets(root: Path) -> tuple[dict, dict, dict]:
    """Project checked shared figure data into jittered native charts and one table."""
    benchmark = checked_input_shapes(root)
    source = "docs/report/data/input_shape_data.json"
    payload = load_json(root / source)
    source_digest = hashlib.sha256((root / source).read_bytes()).hexdigest()
    runs = {
        (run["chunk_source_tokens"], run["chunk_width"], run["repetition"]): run
        for run in benchmark["observations"]
    }
    contrasts = {contrast["kind"]: contrast for contrast in benchmark["contrasts"]}
    expected_runtime = [
        [runs[*shape, repetition]["complete_job_seconds"] for shape in SHAPES]
        for repetition in REPETITIONS
    ]
    expected_paired = [
        [
            next(
                pair["speedup"]
                for pair in contrasts[kind]["repetitions"]
                if pair["repetition"] == repetition
            )
            for kind, *_ in CONTRASTS
        ]
        for repetition in REPETITIONS
    ]
    if (
        payload["purpose"] != "benchmark"
        or payload["campaign_id"] != benchmark["campaign_id"]
        or payload["observations"] != benchmark["observations"]
        or payload["acceptance"] != benchmark["acceptance"]
        or set(payload["source_runs"]) != {run["run_id"] for run in runs.values()}
        or len(payload["source_runs"]) != 9
        or payload["runtime_categories"]
        != [f"{size:,} × {width}" for size, width in SHAPES]
        or len(payload["paired_categories"]) != 3
    ):
        raise ValueError(
            "Input-shape shared publication data differ from the benchmark"
        )

    sources = dict(payload["source_sha256"])
    if payload["source"] not in sources:
        raise ValueError("Input-shape shared data lack the analysis source hash")

    for name, expected in sources.items():
        if hashlib.sha256((root / name).read_bytes()).hexdigest() != expected:
            raise ValueError(f"Input-shape publication source changed: {name}")

    sources[source] = source_digest

    source_runs = [
        dict(campaign_id=benchmark["campaign_id"], run_id=identifier)
        for identifier in payload["source_runs"]
    ]
    charts = {}
    for identifier, name, expected, title, units, formula in (
        (
            "I01",
            "runtime",
            expected_runtime,
            "Repeated input-shape complete-job time",
            "seconds",
            "Raw complete_job_seconds for all three accepted repetitions",
        ),
        (
            "I02",
            "paired",
            expected_paired,
            "Paired input-shape complete-job time ratios",
            "ratio",
            "Named baseline time / candidate time within each repetition; the equal-source-token contrast is long scalar / short batch",
        ),
    ):
        original = payload[f"{name}_series"]
        if (
            len(original) != 3
            or [series["name"] for series in original]
            != [f"R{rep}" for rep in REPETITIONS]
            or [series["values"] for series in original] != expected
            or any(series["xValues"] != [0, 1, 2] for series in original)
        ):
            raise ValueError(
                f"Input-shape shared chart coordinates differ: {identifier}"
            )

        series = [
            dict(
                name=row["name"],
                values=row["values"],
                xValues=[value + offset for value in row["xValues"]],
            )
            for row, offset in zip(original, (-0.08, 0, 0.08), strict=True)
        ]
        if identifier == "I02":
            series.append(dict(name="No change", values=[1, 1], xValues=[-0.4, 2.4]))

        charts[identifier] = dict(
            title=title,
            categories=[],
            source_categories=payload[f"{name}_categories"],
            series=series,
            source_runs=source_runs,
            formula=formula
            + "; category positions 0, 1, 2 have horizontal repetition offsets -0.08, 0, +0.08 only",
            units=units,
            evidence_status="Nine accepted runs; all output comparisons structurally pass, changed-text preservation remains inconclusive",
            source=source,
            source_sha256=source_digest,
        )

    throughput = input_shape_throughput(benchmark)
    if payload.get("throughput") != throughput:
        raise ValueError("Input-shape throughput differs from original work and timing")

    throughput_table = [
        [cell.replace("\n", " ") for cell in row] for row in throughput["table"]
    ]
    return charts, {"I03": payload["table"], "I04": throughput_table}, sources


def refresh_calibration_slide_data(root: Path) -> None:
    """Refresh native supporting-study assets and bind the deck to checked sources."""
    directory = root / "docs/presentation/data"
    data = load_json(directory / "chart-data.json")
    calibration = load_json(root / "docs/report/data/calibration_data.json")

    projections = {
        "L01": (
            "input-volume",
            [0, 1, 2, 5, 3],
            [
                "Tokens/chunk",
                "Chunks/call",
                "Job time (s)",
                "Mean width",
                "Chunk/merge calls",
            ],
        ),
        "L02": (
            "large-scalar",
            [0, 2, 3, 4],
            ["Tokens/chunk", "Job time (s)", "Chunk/merge calls", "Generated tokens"],
        ),
        "L03": ("capacity", [0, 1, 2, 3], calibration["tables"]["capacity"][0]),
    }

    for identifier, (name, columns, header) in projections.items():
        data["tables"][identifier] = [header] + [
            [row[column] for column in columns]
            for row in calibration["tables"][name][1:]
        ]

    chunk_source = "docs/report/data/chunk_size_data.json"
    data["tables"]["H03"] = load_json(root / chunk_source)["table"]
    data["source_sha256"][chunk_source] = hashlib.sha256(
        (root / chunk_source).read_bytes()
    ).hexdigest()

    charts, tables, sources = _input_shape_slide_assets(root)
    data["charts"].update(charts)
    data["tables"].update(tables)
    data["source_sha256"].update(sources)

    af_source = "docs/report/data/af_data.json"
    data["charts"].update(af_chart_data(summarize_af(root)))
    data["source_sha256"].update(load_json(root / af_source)["source_sha256"])
    data["source_sha256"][af_source] = hashlib.sha256(
        (root / af_source).read_bytes()
    ).hexdigest()

    nebula_source = "docs/report/data/nebula_data.json"
    nebula = load_json(root / nebula_source)
    data["charts"].update(nebula_chart_data(checked_nebula(root)))
    data["tables"].update(
        nebula_slide_tables(
            checked_nebula(root), budget=checked_budget_comparison(root)
        )
    )
    data["source_sha256"].update(nebula["source_sha256"])
    data["source_sha256"][nebula_source] = hashlib.sha256(
        (root / nebula_source).read_bytes()
    ).hexdigest()

    followup_source = "docs/report/data/nebula_1024_data.json"
    followup = checked_followup(root)
    followup_payload = load_json(root / followup_source)
    data["charts"].update(followup_charts(followup))
    data["tables"].update(followup_tables(root, followup))
    data["source_sha256"].update(followup_payload["source_sha256"])
    data["source_sha256"][followup_source] = hashlib.sha256(
        (root / followup_source).read_bytes()
    ).hexdigest()

    comparison_source = "docs/report/data/model_comparison_data.json"
    comparison = checked_model_comparison(root)
    comparison_payload = load_json(root / comparison_source)
    data["charts"].update(model_charts(comparison))
    data["tables"]["M07"] = model_table(comparison)
    data["source_sha256"].update(comparison_payload["source_sha256"])
    data["source_sha256"][comparison_source] = hashlib.sha256(
        (root / comparison_source).read_bytes()
    ).hexdigest()

    trace_source = "docs/report/data/trace_analysis_data.json"
    trace_payload = load_json(root / trace_source)
    data["charts"].update(trace_charts(checked_trace_analysis(root)))
    data["source_sha256"].update(trace_payload["source_sha256"])
    data["source_sha256"][trace_source] = hashlib.sha256(
        (root / trace_source).read_bytes()
    ).hexdigest()

    for name, expected in data["source_sha256"].items():
        if hashlib.sha256((root / name).read_bytes()).hexdigest() != expected:
            raise ValueError(f"Presentation source changed: {name}")

    (directory / "chart-data.json").write_text(json.dumps(data, indent=2) + "\n")

    provenance = load_json(directory / "provenance.json")
    input_files = provenance["input_files"]
    input_files.update(data["source_sha256"])

    # The bibliography is shared with the report and can change independently.
    input_files.pop("docs/report/references.bib", None)

    for name in (
        "scripts/update_calibration_presentation.mjs",
        "scripts/af_presentation.mjs",
        "scripts/nebula_presentation.mjs",
        "scripts/nebula_1024_presentation.mjs",
        "scripts/nebula_model_comparison_presentation.mjs",
        "scripts/nebula_trace_presentation.mjs",
        "scripts/update_trace_presentation.mjs",
        "scripts/nebula_related_work_presentation.mjs",
        "scripts/update_related_work_presentation.mjs",
        "research/experiment9-nebula/experiment-matrix.md",
        "research/experiment9-nebula/comparison.md",
        "research/experiment9-nebula/conclusions.md",
        "scripts/preserve_chart_sources.py",
        "src/spark_llm_summarization/publication/chart_sources.py",
        "docs/presentation/data/style.json",
        "src/spark_llm_summarization/publication/validation.py",
        "src/spark_llm_summarization/publication/workbooks.py",
    ):
        input_files[name] = hashlib.sha256((root / name).read_bytes()).hexdigest()

    for name in provenance["output_files"]:
        provenance["output_files"][name] = hashlib.sha256(
            (root / name).read_bytes()
        ).hexdigest()

    (directory / "provenance.json").write_text(json.dumps(provenance, indent=2) + "\n")


def points(element: ET.Element, cache: str) -> list[str]:
    entries = element.findall(f"c:{cache}//c:pt", NS)
    return [
        point.find("c:v", NS).text
        for point in sorted(entries, key=lambda point: int(point.get("idx")))
    ]


def check_axis_bounds(chart: ET.Element, expected: dict, identifier: str) -> None:
    """Reject explicit value-axis limits that hide any retained observation."""
    for axis in chart.findall(".//c:valAx", NS):
        position = axis.find("c:axPos", NS).get("val")
        coordinate = "values" if position in {"l", "r"} else "xValues"
        values = [
            value
            for series in expected["series"]
            for value in series.get(coordinate, [])
        ]
        if not values:
            continue

        for name, observed in (("min", min(values)), ("max", max(values))):
            boundary = axis.find(f"c:scaling/c:{name}", NS)
            if boundary is None:
                continue

            limit = float(boundary.get("val"))
            outside = (
                observed < limit - 1e-12 if name == "min" else observed > limit + 1e-12
            )
            if outside:
                raise ValueError(
                    f"Chart axis excludes an observation: {identifier}/{name}={limit}, value={observed}"
                )


def verify_presentation(root: Path, register: dict) -> dict:
    """Verify slide ownership, source hashes and native chart coordinates."""
    directory = root / "docs/presentation"
    provenance = load_json(directory / "data/provenance.json")
    required = {
        "docs/presentation/presentation.pptx",
        "docs/presentation/data/chart-data.json",
        "docs/presentation/data/slide-manifest.json",
    }
    if set(provenance["output_files"]) != required:
        raise ValueError("Presentation provenance has an incompatible scope")

    for section in ("input_files", "output_files"):
        for name, expected in provenance[section].items():
            path = root / name
            if (
                not path.resolve().is_relative_to(root.resolve())
                or path.is_symlink()
                or not path.is_file()
                or hashlib.sha256(path.read_bytes()).hexdigest() != expected
            ):
                raise ValueError(
                    f"Presentation file is missing, changed or unsafe: {name}"
                )

    manifest = load_json(directory / "data/slide-manifest.json")
    data = load_json(directory / "data/chart-data.json")
    for name, expected in data["source_sha256"].items():
        if hashlib.sha256((root / name).read_bytes()).hexdigest() != expected:
            raise ValueError(f"Presentation source changed: {name}")

    chunk_table = load_json(root / "docs/report/data/chunk_size_data.json")["table"]
    if data["tables"].get("H03") != chunk_table:
        raise ValueError("Chunk-size native table source differs: H03")

    charts, tables, sources = _input_shape_slide_assets(root)
    for identifier, expected in af_chart_data(summarize_af(root)).items():
        if data["charts"].get(identifier) != expected:
            raise ValueError(f"AF native chart source differs: {identifier}")
    for identifier, expected in nebula_chart_data(checked_nebula(root)).items():
        if data["charts"].get(identifier) != expected:
            raise ValueError(f"Nebula native chart source differs: {identifier}")
    for identifier, expected in nebula_slide_tables(
        checked_nebula(root), budget=checked_budget_comparison(root)
    ).items():
        if data["tables"].get(identifier) != expected:
            raise ValueError(f"Nebula native table source differs: {identifier}")
    followup = checked_followup(root)
    for identifier, expected in followup_charts(followup).items():
        if data["charts"].get(identifier) != expected:
            raise ValueError(f"Follow-up native chart source differs: {identifier}")
    for identifier, expected in followup_tables(root, followup).items():
        if data["tables"].get(identifier) != expected:
            raise ValueError(f"Follow-up native table source differs: {identifier}")

    comparison = checked_model_comparison(root)
    for identifier, expected in model_charts(comparison).items():
        if data["charts"].get(identifier) != expected:
            raise ValueError(f"Model-comparison chart source differs: {identifier}")
    if data["tables"].get("M07") != model_table(comparison):
        raise ValueError("Model-comparison native table source differs: M07")

    for identifier, expected in trace_charts(checked_trace_analysis(root)).items():
        if data["charts"].get(identifier) != expected:
            raise ValueError(f"Trace-analysis chart source differs: {identifier}")

    for identifier, expected in charts.items():
        if data["charts"].get(identifier) != expected:
            raise ValueError(f"Input-shape native chart source differs: {identifier}")
    for identifier, values in tables.items():
        if data["tables"].get(identifier) != values:
            raise ValueError(f"Input-shape native table source differs: {identifier}")
    if any(
        data["source_sha256"].get(name) != digest for name, digest in sources.items()
    ):
        raise ValueError("Presentation omits an input-shape source hash")

    checked = 0
    workbook_cells = 0
    with ZipFile(directory / "presentation.pptx") as archive:
        for slide in manifest["slides"]:
            number = slide["number"]
            document = ET.fromstring(archive.read(f"ppt/slides/slide{number}.xml"))
            relationships = ET.fromstring(
                archive.read(f"ppt/slides/_rels/slide{number}.xml.rels")
            )
            targets = {item.get("Id"): item.get("Target") for item in relationships}
            if table_key := slide.get("native_table"):
                tables = document.findall(".//a:tbl", NS)
                if len(tables) != 1:
                    raise ValueError(f"Native table count differs on slide {number}")

                values = [
                    [
                        "".join(text.text or "" for text in cell.findall(".//a:t", NS))
                        for cell in row.findall("a:tc", NS)
                    ]
                    for row in tables[0].findall("a:tr", NS)
                ]
                if values != data["tables"][table_key]:
                    raise ValueError(f"Native table values differ: {table_key}")

            references = document.findall(".//c:chart", NS)
            if len(references) != len(slide["charts"]):
                raise ValueError(f"Native chart count differs on slide {number}")

            for reference, identifier in zip(references, slide["charts"], strict=True):
                member = posixpath.normpath(
                    posixpath.join(
                        "ppt/slides", targets[reference.get(f"{{{NS['r']}}}id")]
                    )
                ).lstrip("/")
                chart = ET.fromstring(archive.read(member))
                series = chart.findall(".//c:ser", NS)
                expected = data["charts"][identifier]
                check_axis_bounds(chart, expected, identifier)
                if len(series) != len(expected["series"]):
                    raise ValueError(f"Series count differs: {identifier}")

                if identifier in {"I01", "I02"}:
                    if chart.find(".//c:scatterChart", NS) is None or chart.findall(
                        ".//c:errBars", NS
                    ):
                        raise ValueError(
                            f"Input-shape chart must show raw scatter points: {identifier}"
                        )

                    text = " ".join(
                        item.text or "" for item in document.findall(".//a:t", NS)
                    )
                    if any(
                        category not in text
                        for category in expected["source_categories"]
                    ):
                        raise ValueError(
                            f"Input-shape native category labels differ: {identifier}"
                        )

                    for actual, original in zip(
                        series, expected["series"], strict=True
                    ):
                        marker = actual.find("c:marker/c:symbol", NS)
                        if original["name"] != "No change" and (
                            marker is None or marker.get("val") == "none"
                        ):
                            raise ValueError(
                                f"Input-shape repetition marker is missing: {identifier}"
                            )

                for actual, original in zip(series, expected["series"], strict=True):
                    for cache, values in (
                        (
                            "yVal" if original.get("xValues") else "val",
                            original["values"],
                        ),
                        *(
                            ([("xVal", original["xValues"])])
                            if original.get("xValues")
                            else []
                        ),
                    ):
                        encoded = [float(value) for value in points(actual, cache)]
                        if encoded != [float(f"{value:.15g}") for value in values]:
                            raise ValueError(
                                f"Native chart coordinates differ: {identifier}/{original['name']}"
                            )
                        checked += len(encoded)

                    if (
                        not original.get("xValues")
                        and points(actual, "cat") != expected["categories"]
                    ):
                        raise ValueError(f"Chart categories differ: {identifier}")

                workbook_cells += check_chart_workbook(archive, member, chart)

        workbooks = [name for name in archive.namelist() if name.endswith(".xlsx")]
        slide_members = [
            name
            for name in archive.namelist()
            if re.fullmatch(r"ppt/slides/slide\d+\.xml", name)
        ]
        if len(workbooks) != len(register["charts"]) or len(slide_members) != len(
            manifest["slides"]
        ):
            raise ValueError("Slide or embedded workbook count differs")

        slide_text = "\n".join(archive.read(name).decode() for name in slide_members)
        if re.search(
            r"TODO|FIXME|SPARK-LLM|ECE 750|will be implemented|results will be added",
            slide_text,
            re.I,
        ):
            raise ValueError(
                "Development text or project/course title remains on a slide"
            )

    return dict(
        slides=len(slide_members),
        native_charts=len(register["charts"]),
        embedded_workbooks=len(workbooks),
        verified_numeric_points=checked,
        verified_workbook_cells=workbook_cells,
    )
