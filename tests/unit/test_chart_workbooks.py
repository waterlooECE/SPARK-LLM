"""Reject chart workbooks whose editable cells differ from displayed evidence."""

import io
import json
import re
from pathlib import Path
import unittest
import xml.etree.ElementTree as ET
from zipfile import ZipFile

from spark_llm_summarization.publication.workbooks import (
    CHART,
    RELATIONSHIP,
    _related_member,
    check_chart_workbook,
)


SOURCE = Path(__file__).resolve().parents[2] / "docs/presentation/presentation.pptx"
SHEET = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"


class ChartWorkbookTests(unittest.TestCase):
    def test_all_saved_chart_cells_match_their_displayed_caches(self):
        manifest = json.loads((SOURCE.parent / "data/slide-manifest.json").read_text())
        expected_charts = sum(len(slide["charts"]) for slide in manifest["slides"])

        with ZipFile(SOURCE) as archive:
            charts = [
                member
                for member in archive.namelist()
                if "/charts/" in member and member.endswith(".xml")
            ]
            self.assertEqual(len(charts), expected_charts)
            self.assertGreater(expected_charts, 0)

            for member in charts:
                with self.subTest(member=member):
                    chart = ET.fromstring(archive.read(member))
                    self.assertGreater(check_chart_workbook(archive, member, chart), 0)

    def test_changed_editable_value_fails_even_when_chart_caches_are_unchanged(self):
        with ZipFile(SOURCE) as original:
            payload = {name: original.read(name) for name in original.namelist()}
            chart_member = next(
                name for name in payload if re.search(r"/charts/chart\d+\.xml$", name)
            )
            chart = ET.fromstring(payload[chart_member])
            external = chart.find(f"{{{CHART}}}externalData")
            workbook_member = _related_member(
                original, chart_member, external.get(f"{{{RELATIONSHIP}}}id")
            )
            formula = chart.find(f".//{{{CHART}}}numRef/{{{CHART}}}f").text
            address = formula.rsplit("!", 1)[1].split(":")[0].replace("$", "")

        for fault in ("number", "missing value", "formula"):
            edited = dict(payload)
            saved_workbook = io.BytesIO()
            with (
                ZipFile(io.BytesIO(payload[workbook_member])) as workbook,
                ZipFile(saved_workbook, "w") as saved,
            ):
                for entry in workbook.infolist():
                    content = workbook.read(entry)
                    if entry.filename == "xl/worksheets/sheet1.xml":
                        sheet = ET.fromstring(content)
                        cell = sheet.find(f".//{{{SHEET}}}c[@r='{address}']")
                        value = cell.find(f"{{{SHEET}}}v")
                        if fault == "number":
                            value.text = str(float(value.text) + 1)
                        elif fault == "missing value":
                            cell.remove(value)
                        else:
                            ET.SubElement(cell, f"{{{SHEET}}}f").text = "1+1"

                        content = ET.tostring(sheet)
                    saved.writestr(entry, content)

            edited[workbook_member] = saved_workbook.getvalue()
            presentation = io.BytesIO()
            with ZipFile(presentation, "w") as saved:
                for name, content in edited.items():
                    saved.writestr(name, content)

            with self.subTest(fault=fault), ZipFile(presentation) as archive:
                with self.assertRaisesRegex(ValueError, "workbook"):
                    for member in archive.namelist():
                        if "/charts/" in member and member.endswith(".xml"):
                            check_chart_workbook(
                                archive, member, ET.fromstring(archive.read(member))
                            )
