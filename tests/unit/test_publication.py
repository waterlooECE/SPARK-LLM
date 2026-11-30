"""Check publication provenance across retries and edited PowerPoint values."""

import hashlib
import json
from pathlib import Path
import re
import shutil
import tempfile
import unittest
import xml.etree.ElementTree as ET
from zipfile import ZipFile

from spark_llm_summarization.publication.validation import (
    NS,
    build_evidence_register,
    verify_presentation,
)

ROOT = Path(__file__).resolve().parents[2]


class PublicationTests(unittest.TestCase):
    def test_weak_scaling_baseline_links_to_accepted_retry(self):
        register = build_evidence_register(ROOT)
        data = json.loads((ROOT / "docs/presentation/data/chart-data.json").read_text())
        reference = next(
            run
            for run in data["charts"]["S02A"]["source_runs"]
            if run["run_id"] == "r003-n16-a-p1-b1"
        )
        baseline = register["runs"][
            reference["campaign_id"] + "/" + reference["run_id"]
        ]

        self.assertIn("attempt-0002/result/timing.json", baseline["timing_member"])
        self.assertIn(
            "attempt-0002/result/resolved-config.json", baseline["config_member"]
        )
        self.assertEqual(
            baseline["source_archive"], "evidence/workload-scaling/campaign.tar.gz"
        )

    def test_changed_values_or_clipped_axis_are_rejected_with_updated_checksum(
        self,
    ):
        register = build_evidence_register(ROOT)
        directory = ROOT / "docs/presentation"
        provenance = json.loads((directory / "data/provenance.json").read_text())
        data = json.loads((directory / "data/chart-data.json").read_text())
        required = (
            set(provenance["input_files"])
            | set(provenance["output_files"])
            | set(data["source_sha256"])
        )

        for fault in ("coordinate", "axis", "whisker", "table"):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                for name in required:
                    destination = root / name
                    destination.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(ROOT / name, destination)

                release = root / "docs/presentation/presentation.pptx"
                with ZipFile(release) as archive:
                    payload = {name: archive.read(name) for name in archive.namelist()}

                chart_members = [
                    name
                    for name in payload
                    if re.fullmatch(r"ppt/(?:slides/)?charts/chart\d+\.xml", name)
                ]
                if fault == "coordinate":
                    member = chart_members[0]
                    chart = ET.fromstring(payload[member])
                    value = next(
                        node
                        for field in ("val", "yVal")
                        for node in chart.findall(f".//c:ser/c:{field}//c:pt/c:v", NS)
                    )
                    value.text = str(float(value.text) + 1)
                    expected_error = "Native chart coordinates differ"
                elif fault == "axis":
                    member = chart_members[0]
                    chart = ET.fromstring(payload[member])
                    scaling = chart.find(".//c:valAx/c:scaling", NS)
                    lower_bound = scaling.find("c:min", NS)
                    if lower_bound is None:
                        lower_bound = ET.SubElement(scaling, f"{{{NS['c']}}}min")

                    lower_bound.set("val", "10e6")
                    expected_error = "Chart axis excludes an observation"
                elif fault == "whisker":
                    member = next(
                        name
                        for name in chart_members
                        if ET.fromstring(payload[name]).find(".//c:errBars/c:plus", NS)
                        is not None
                    )
                    chart = ET.fromstring(payload[member])
                    value = chart.find(".//c:errBars/c:plus//c:pt/c:v", NS)
                    value.text = str(float(value.text) + 1)
                    expected_error = "Observed range bounds differ"
                else:
                    table_slide = next(
                        slide
                        for slide in register["slides"]
                        if slide.get("native_table") == "P07"
                    )
                    member = f"ppt/slides/slide{table_slide['number']}.xml"
                    chart = ET.fromstring(payload[member])
                    value = chart.find(".//a:tbl/a:tr[2]/a:tc[3]//a:t", NS)
                    value.text = "999.99"
                    expected_error = "Native table values differ"

                payload[member] = ET.tostring(chart)
                with ZipFile(release, "w") as archive:
                    for name, content in payload.items():
                        archive.writestr(name, content)

                provenance["output_files"]["docs/presentation/presentation.pptx"] = (
                    hashlib.sha256(release.read_bytes()).hexdigest()
                )
                (root / "docs/presentation/data/provenance.json").write_text(
                    json.dumps(provenance)
                )

                with self.assertRaisesRegex(ValueError, expected_error):
                    verify_presentation(root, register)
