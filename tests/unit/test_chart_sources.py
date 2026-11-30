"""Check exact chart preservation and refusal to overwrite changed measurements."""

from pathlib import Path
import posixpath
import re
import tempfile
import unittest
import xml.etree.ElementTree as ET
from zipfile import ZipFile

from spark_llm_summarization.publication.chart_sources import (
    preserve_chart_sources,
    prepare_excel_chart_caches,
)


SOURCE = Path(__file__).resolve().parents[2] / "docs/presentation/presentation.pptx"
CHART = "http://schemas.openxmlformats.org/drawingml/2006/chart"
DRAWING = "http://schemas.openxmlformats.org/drawingml/2006/main"


class ChartSourceTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="chart source preservation ")
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.candidate = self.directory / "candidate.pptx"
        self.output = self.directory / "output.pptx"
        with ZipFile(SOURCE) as source, ZipFile(self.candidate, "w") as candidate:
            presentation = ET.fromstring(source.read("ppt/presentation.xml"))
            self.slide_order = list(
                range(1, len(presentation.findall(".//{*}sldId")) + 1)
            )
            self.chart_count = len(
                [name for name in source.namelist() if name.endswith(".xlsx")]
            )
            self.chart_member = next(
                name
                for name in source.namelist()
                if re.search(r"/charts/chart\d+\.xml$", name)
                and ET.fromstring(source.read(name)).find(".//{*}legend/{*}legendPos")
                is not None
            )
            self.style_owner = next(
                number
                for number in self.slide_order
                if f"charts/{Path(self.chart_member).name}".encode()
                in source.read(f"ppt/slides/_rels/slide{number}.xml.rels")
            )

            for member in source.infolist():
                if (
                    member.filename.endswith(".xlsx")
                    or "/charts/_rels/" in member.filename
                ):
                    continue
                candidate.writestr(member, source.read(member))

    def changed_chart(self, change):
        path = self.directory / "styled.pptx"
        with ZipFile(self.candidate) as source, ZipFile(path, "w") as edited:
            for member in source.infolist():
                content = source.read(member)
                if member.filename == self.chart_member:
                    document = ET.fromstring(content)
                    change(document)
                    content = ET.tostring(document)
                edited.writestr(member, content)
        return path

    def test_missing_workbooks_return_with_original_chart_and_workbook_bytes(self):
        result = preserve_chart_sources(
            SOURCE, self.candidate, self.output, self.slide_order
        )

        self.assertEqual(result["restored_charts"], self.chart_count)
        with ZipFile(SOURCE) as source, ZipFile(self.output) as output:
            parts = [
                name
                for name in source.namelist()
                if "/charts/" in name or name.endswith(".xlsx")
            ]
            for name in parts:
                with self.subTest(part=name):
                    self.assertEqual(output.read(name), source.read(name))
            self.assertEqual(
                output.read("ppt/slides/slide7.xml"),
                source.read("ppt/slides/slide7.xml"),
            )

    def test_excel_cache_precision_preserves_embedded_workbooks_and_formulas(self):
        prepare_excel_chart_caches(SOURCE, self.output)

        with ZipFile(SOURCE) as source, ZipFile(self.output) as output:
            for name in source.namelist():
                if name.endswith(".xlsx"):
                    self.assertEqual(output.read(name), source.read(name))

                if re.search(r"/charts/chart\d+\.xml$", name):
                    before = ET.fromstring(source.read(name))
                    after = ET.fromstring(output.read(name))
                    self.assertEqual(
                        [node.text for node in before.findall(f".//{{{CHART}}}f")],
                        [node.text for node in after.findall(f".//{{{CHART}}}f")],
                    )
                    for original, saved in zip(
                        before.findall(
                            f".//{{{CHART}}}numCache/{{{CHART}}}pt/{{{CHART}}}v"
                        ),
                        after.findall(
                            f".//{{{CHART}}}numCache/{{{CHART}}}pt/{{{CHART}}}v"
                        ),
                        strict=True,
                    ):
                        self.assertEqual(
                            float(saved.text), float(f"{float(original.text):.15g}")
                        )

    def test_changed_measurement_is_rejected_before_any_output_is_written(self):
        damaged = self.directory / "changed.pptx"
        with ZipFile(self.candidate) as source, ZipFile(damaged, "w") as changed:
            for member in source.infolist():
                content = source.read(member)
                if member.filename == self.chart_member:
                    document = ET.fromstring(content)
                    value = document.find(".//{*}numCache/{*}pt/{*}v")
                    value.text = str(float(value.text) + 1)
                    content = ET.tostring(document)
                changed.writestr(member, content)

        with self.assertRaisesRegex(ValueError, "Chart values changed"):
            preserve_chart_sources(SOURCE, damaged, self.output, self.slide_order)

        self.assertFalse(self.output.exists())

    def test_relocated_chart_keeps_original_workbook_and_valid_relative_target(self):
        with ZipFile(self.candidate) as archive:
            payload = {name: archive.read(name) for name in archive.namelist()}
        relocated = f"ppt/relocated/charts/{Path(self.chart_member).name}"
        payload[relocated] = payload.pop(self.chart_member)
        relationship_name = f"ppt/slides/_rels/slide{self.style_owner}.xml.rels"
        relationships = ET.fromstring(payload[relationship_name])
        for relationship in relationships:
            target = posixpath.normpath(
                posixpath.join("ppt/slides", relationship.get("Target", ""))
            ).lstrip("/")
            if target == self.chart_member:
                relationship.set("Target", posixpath.relpath(relocated, "ppt/slides"))
        payload[relationship_name] = ET.tostring(relationships)
        moved = self.directory / "moved.pptx"
        with ZipFile(moved, "w") as archive:
            for name, content in payload.items():
                archive.writestr(name, content)

        preserve_chart_sources(SOURCE, moved, self.output, self.slide_order)

        with ZipFile(SOURCE) as original, ZipFile(self.output) as saved:
            self.assertEqual(saved.read(relocated), original.read(self.chart_member))
            directory, filename = posixpath.split(relocated)
            content = saved.read(f"{directory}/_rels/{filename}.rels")
            self.assertNotIn(b"ns0:", content)
            for relationship in ET.fromstring(content):
                member = posixpath.normpath(
                    posixpath.join(directory, relationship.get("Target"))
                )
                self.assertTrue(member.startswith("ppt/embeddings/"))
                self.assertEqual(saved.read(member), original.read(member))

    def test_opted_in_styles_keep_original_data_formulas_and_workbooks(self):
        def restyle(document):
            series = document.find(f".//{{{CHART}}}ser")
            paint = series.find(f"{{{CHART}}}spPr")
            paint.clear()
            fill = ET.SubElement(paint, f"{{{DRAWING}}}solidFill")
            ET.SubElement(fill, f"{{{DRAWING}}}srgbClr", {"val": "FF00FF"})
            marker = series.find(f"{{{CHART}}}marker")
            if marker is None:
                marker = ET.Element(f"{{{CHART}}}marker")
                series.insert(list(series).index(paint) + 1, marker)
            marker.clear()
            ET.SubElement(marker, f"{{{CHART}}}symbol", {"val": "diamond"})
            document.find(f".//{{{CHART}}}legend/{{{CHART}}}legendPos").set(
                "val", "right"
            )
            scaling = document.find(f".//{{{CHART}}}valAx/{{{CHART}}}scaling")
            scaling.clear()
            ET.SubElement(scaling, f"{{{CHART}}}max", {"val": "1"})

        candidate = self.changed_chart(restyle)
        result = preserve_chart_sources(
            SOURCE,
            candidate,
            self.output,
            self.slide_order,
            candidate_style_slides=[self.style_owner],
        )

        self.assertEqual(result["styled_charts"], 1)
        with ZipFile(SOURCE) as source, ZipFile(self.output) as output:
            original = source.read(self.chart_member)
            saved = output.read(self.chart_member)
            document = ET.fromstring(saved)
            series = document.find(f".//{{{CHART}}}ser")
            self.assertEqual(
                series.find(
                    f"{{{CHART}}}spPr/{{{DRAWING}}}solidFill/{{{DRAWING}}}srgbClr"
                ).get("val"),
                "FF00FF",
            )
            self.assertEqual(
                series.find(f"{{{CHART}}}marker/{{{CHART}}}symbol").get("val"),
                "diamond",
            )
            self.assertEqual(
                document.find(f".//{{{CHART}}}legend/{{{CHART}}}legendPos").get("val"),
                "right",
            )
            for field in (
                "tx",
                "cat",
                "val",
                "xVal",
                "yVal",
                "numCache",
                "strCache",
                "f",
                "externalData",
                "valAx",
                "catAx",
            ):
                pattern = (
                    rb"<c:"
                    + field.encode()
                    + rb"(?:\s[^>]*)?>.*?</c:"
                    + field.encode()
                    + rb">"
                )
                self.assertEqual(
                    re.findall(pattern, original, re.DOTALL),
                    re.findall(pattern, saved, re.DOTALL),
                    field,
                )
            for name in source.namelist():
                if name.endswith(".xlsx") or (
                    "/charts/" in name and name != self.chart_member
                ):
                    self.assertEqual(output.read(name), source.read(name), name)

    def test_opted_in_style_rejects_series_names_or_order_changes(self):
        for field in ("name", "order"):
            with self.subTest(field=field):

                def change(document):
                    series = document.find(f".//{{{CHART}}}ser")
                    if field == "name":
                        series.find(
                            f"{{{CHART}}}tx/{{{CHART}}}v"
                        ).text = "Other condition"
                    else:
                        series.find(f"{{{CHART}}}order").set("val", "99")

                candidate = self.changed_chart(change)
                with self.assertRaisesRegex(ValueError, "series order or names"):
                    preserve_chart_sources(
                        SOURCE,
                        candidate,
                        self.output,
                        self.slide_order,
                        candidate_style_slides=[self.style_owner],
                    )
                self.assertFalse(self.output.exists())

    def test_opted_in_style_requires_a_source_chart_owner(self):
        for owner in (0, len(self.slide_order) + 1, 1):
            with self.subTest(owner=owner):
                with self.assertRaisesRegex(
                    ValueError, "slide numbers|no source charts"
                ):
                    preserve_chart_sources(
                        SOURCE,
                        self.candidate,
                        self.output,
                        self.slide_order,
                        candidate_style_slides=[owner],
                    )
                self.assertFalse(self.output.exists())

    def test_existing_output_is_preserved(self):
        self.output.write_bytes(b"keep this result")

        with self.assertRaises(FileExistsError):
            preserve_chart_sources(
                SOURCE, self.candidate, self.output, self.slide_order
            )

        self.assertEqual(self.output.read_bytes(), b"keep this result")

    def test_explicit_new_slide_keeps_its_authored_chart(self):
        order = self.slide_order.copy()
        with ZipFile(SOURCE) as source:
            owner = next(
                number
                for number in order
                if b"<c:chart " in source.read(f"ppt/slides/slide{number}.xml")
            )
        order[owner - 1] = 0

        result = preserve_chart_sources(SOURCE, self.candidate, self.output, order)

        self.assertLess(result["restored_charts"], self.chart_count)
        with ZipFile(self.candidate) as candidate, ZipFile(self.output) as output:
            name = f"ppt/slides/slide{owner}.xml"
            self.assertEqual(output.read(name), candidate.read(name))
