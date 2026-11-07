"""Reject chart workbooks whose editable cells differ from displayed evidence."""

import io
from pathlib import Path
import unittest
import xml.etree.ElementTree as ET
from zipfile import ZipFile

from spark_llm_summarization.publication.workbooks import check_chart_workbook


SOURCE = Path(__file__).resolve().parents[2] / "docs/presentation/presentation.pptx"
SHEET = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"


class ChartWorkbookTests(unittest.TestCase):
    def test_all_saved_chart_cells_match_their_displayed_caches(self):
        with ZipFile(SOURCE) as archive:
            charts = [
                member
                for member in archive.namelist()
                if "/charts/" in member and member.endswith(".xml")
            ]
            cells = sum(
                check_chart_workbook(
                    archive, member, ET.fromstring(archive.read(member))
                )
                for member in charts
            )

        self.assertEqual(len(charts), 52)
        self.assertGreater(cells, 3000)

    def test_changed_editable_value_fails_even_when_chart_caches_are_unchanged(self):
        with ZipFile(SOURCE) as original:
            payload = {name: original.read(name) for name in original.namelist()}

        for fault in ("number", "label", "formula"):
            edited = dict(payload)
            workbook_member = next(name for name in payload if name.endswith(".xlsx"))
            saved_workbook = io.BytesIO()
            with (
                ZipFile(io.BytesIO(payload[workbook_member])) as workbook,
                ZipFile(saved_workbook, "w") as saved,
            ):
                for entry in workbook.infolist():
                    content = workbook.read(entry)
                    if entry.filename == "xl/worksheets/sheet1.xml":
                        sheet = ET.fromstring(content)
                        if fault == "label":
                            sheet.find(
                                f".//{{{SHEET}}}c[@r='A2']//{{{SHEET}}}t"
                            ).text = "Wrong category"
                        else:
                            cell = next(
                                item
                                for item in sheet.findall(f".//{{{SHEET}}}c")
                                if item.get("t") in (None, "n")
                            )
                            if fault == "number":
                                cell.find(f"{{{SHEET}}}v").text = "12345"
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
