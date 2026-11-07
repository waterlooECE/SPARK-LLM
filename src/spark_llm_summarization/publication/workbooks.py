"""Check that editable chart workbooks contain the displayed series values."""

import io
import math
import posixpath
import re
import xml.etree.ElementTree as ET
from zipfile import ZipFile


CHART = "http://schemas.openxmlformats.org/drawingml/2006/chart"
SHEET = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
RELATIONSHIP = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
NS = {"c": CHART, "s": SHEET}


def _related_member(archive: ZipFile, source: str, identifier: str) -> str:
    path = posixpath.join(
        posixpath.dirname(source), "_rels", posixpath.basename(source) + ".rels"
    )
    matches = [
        item
        for item in ET.fromstring(archive.read(path))
        if item.get("Id") == identifier
    ]
    if len(matches) != 1 or matches[0].get("TargetMode") == "External":
        raise ValueError(f"Missing or external chart workbook relationship: {source}")

    target = matches[0].get("Target", "")
    member = posixpath.normpath(
        target.lstrip("/")
        if target.startswith("/")
        else posixpath.join(posixpath.dirname(source), target)
    )
    if member.startswith("../") or member not in archive.namelist():
        raise ValueError(f"Missing chart workbook member: {member}")

    return member


def _cell_value(cell: ET.Element, strings: list[str]) -> str:
    if cell.find("s:f", NS) is not None:
        raise ValueError("Chart workbook series must use literal worksheet cells")

    if cell.get("t") == "inlineStr":
        return "".join(item.text or "" for item in cell.findall(".//s:t", NS))

    value = cell.find("s:v", NS)
    if value is None or value.text is None:
        raise ValueError("Chart workbook series contains a blank cell")

    if cell.get("t") == "s":
        return strings[int(value.text)]

    if cell.get("t") in (None, "n"):
        return format(float(value.text), ".15g")

    raise ValueError(f"Unsupported chart workbook cell type: {cell.get('t')}")


def check_chart_workbook(archive: ZipFile, member: str, chart: ET.Element) -> int:
    """Validate literal column references used by the maintained native charts.

    Compare worksheet cells with numeric and string caches. Numeric comparison
    uses the same 15-significant-digit policy as publication coordinates.
    """
    external = chart.find("c:externalData", NS)
    if external is None:
        raise ValueError(f"Chart has no embedded workbook: {member}")

    target = _related_member(archive, member, external.get(f"{{{RELATIONSHIP}}}id"))
    checked = 0
    with ZipFile(io.BytesIO(archive.read(target))) as workbook:
        strings = []
        if "xl/sharedStrings.xml" in workbook.namelist():
            strings = [
                "".join(item.text or "" for item in entry.findall(".//s:t", NS))
                for entry in ET.fromstring(workbook.read("xl/sharedStrings.xml"))
            ]

        sheets = {}
        for sheet in ET.fromstring(workbook.read("xl/workbook.xml")).findall(
            "s:sheets/s:sheet", NS
        ):
            sheet_member = _related_member(
                workbook, "xl/workbook.xml", sheet.get(f"{{{RELATIONSHIP}}}id")
            )
            sheets[sheet.get("name")] = {
                cell.get("r"): cell
                for cell in ET.fromstring(workbook.read(sheet_member)).findall(
                    ".//s:c", NS
                )
            }

        references = chart.findall(".//c:numRef", NS) + chart.findall(".//c:strRef", NS)
        for reference in references:
            formula = reference.find("c:f", NS).text
            sheet_name, area = formula.rsplit("!", 1)
            sheet_name = sheet_name.strip("'").replace("''", "'")
            match = re.fullmatch(
                r"\$?([A-Z]+)\$?([1-9]\d*)(?::\$?\1\$?([1-9]\d*))?", area
            )
            if match is None or sheet_name not in sheets:
                raise ValueError(f"Unsupported chart workbook reference: {formula}")

            column, first, last = match.groups()
            rows = range(int(first), int(last or first) + 1)
            points = sorted(
                reference.findall(".//c:pt", NS),
                key=lambda point: int(point.get("idx")),
            )
            if [int(point.get("idx")) for point in points] != list(range(len(rows))):
                raise ValueError(f"Chart workbook cache coverage differs: {formula}")

            for row, point in zip(rows, points, strict=True):
                cell = sheets[sheet_name].get(f"{column}{row}")
                if cell is None:
                    raise ValueError(f"Missing chart workbook cell: {formula}/{row}")

                actual = _cell_value(cell, strings)
                cached = point.find("c:v", NS).text or ""
                if reference.tag == f"{{{CHART}}}numRef":
                    if not all(
                        math.isfinite(float(value)) for value in (actual, cached)
                    ):
                        raise ValueError(f"Nonfinite chart workbook value: {formula}")

                    cached = format(float(cached), ".15g")

                if actual != cached:
                    raise ValueError(
                        f"Chart workbook value differs: {member}/{formula}"
                    )

                checked += 1

    return checked
