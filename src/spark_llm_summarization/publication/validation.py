"""Check publication provenance and editable PowerPoint data against saved records."""

import csv
import hashlib
import json
from pathlib import Path
import posixpath
import re
import xml.etree.ElementTree as ET
from zipfile import ZipFile

NS = {
    "a": "http://schemas.openxmlformats.org/drawingml/2006/main",
    "c": "http://schemas.openxmlformats.org/drawingml/2006/chart",
    "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
}
CHART_FINDINGS = {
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
    "S01": ["E12"],
    "S02": ["E13"],
    "N01": ["E06", "E08"],
    "N02": ["E06", "E08"],
    "N03": ["E07"],
    "N06": [],
    "N07": ["E09"],
    "N08": ["E09"],
    "N09": ["E09"],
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
    if len(indexed) != 120:
        raise ValueError(
            "The publication register must cover 120 distinct accepted runs"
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


def points(element: ET.Element, cache: str) -> list[str]:
    entries = element.findall(f"c:{cache}//c:pt", NS)
    return [
        point.find("c:v", NS).text
        for point in sorted(entries, key=lambda point: int(point.get("idx")))
    ]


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

    checked = 0
    with ZipFile(directory / "presentation.pptx") as archive:
        for slide in manifest["slides"]:
            number = slide["number"]
            document = ET.fromstring(archive.read(f"ppt/slides/slide{number}.xml"))
            relationships = ET.fromstring(
                archive.read(f"ppt/slides/_rels/slide{number}.xml.rels")
            )
            targets = {item.get("Id"): item.get("Target") for item in relationships}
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
                if len(series) != len(expected["series"]):
                    raise ValueError(f"Series count differs: {identifier}")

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
    )
