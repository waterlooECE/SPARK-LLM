"""Apply the publication chart display to native PowerPoint charts and worksheets."""

from copy import deepcopy
import io
import json
import re
import xml.etree.ElementTree as ET
from zipfile import ZipFile

from .chart_display import display_chart, error_distances
from .chart_sources import CHART, RELATIONSHIP, _charts, _relationships_path
from .workbooks import SHEET, _related_member


DRAWING = "http://schemas.openxmlformats.org/drawingml/2006/main"
PRESENTATION = "http://schemas.openxmlformats.org/presentationml/2006/main"
NS = {"a": DRAWING, "c": CHART, "p": PRESENTATION, "s": SHEET}
for prefix, namespace in {**NS, "r": RELATIONSHIP}.items():
    ET.register_namespace(prefix, namespace)


def _tag(name):
    prefix, local = name.split(":")
    return f"{{{NS[prefix]}}}{local}"


def _add(parent, name, value=None, **attributes):
    node = ET.SubElement(parent, _tag(name), attributes)
    if value is not None:
        node.text = value

    return node


def _xml(element):
    return ET.tostring(element, encoding="utf-8", xml_declaration=True)


def _column_name(number):
    letters = ""
    while number:
        number, digit = divmod(number - 1, 26)
        letters = chr(65 + digit) + letters

    return letters


class ChartWorksheet:
    """Append display coordinates and bounds after the original measurement cells."""

    def __init__(self, workbook):
        document = ET.fromstring(workbook.read("xl/workbook.xml"))
        sheet = document.find("s:sheets/s:sheet", NS)
        self.name = sheet.get("name")
        self.member = _related_member(
            workbook,
            "xl/workbook.xml",
            sheet.get(f"{{{RELATIONSHIP}}}id"),
        )
        self.content = ET.fromstring(workbook.read(self.member))
        self.dimension = self.content.find("s:dimension", NS)
        last_column = re.search(r"([A-Z]+)\d+$", self.dimension.get("ref"))[1]
        self.column = 0
        for letter in last_column:
            self.column = 26 * self.column + ord(letter) - 64

        self.data = self.content.find("s:sheetData", NS)
        self.rows = {int(row.get("r")): row for row in self.data}

    def _cell(self, address, row, value):
        if row not in self.rows:
            self.rows[row] = _add(self.data, "s:row", r=str(row))

        cell = _add(self.rows[row], "s:c", r=address)
        if isinstance(value, str):
            cell.set("t", "inlineStr")
            _add(_add(cell, "s:is"), "s:t", value)
        else:
            _add(cell, "s:v", format(value, ".15g"))

    def append(self, label, values):
        self.column += 1
        column = _column_name(self.column)
        self._cell(column + "1", 1, label)
        for row, value in enumerate(values, 2):
            self._cell(column + str(row), row, value)

        self.dimension.set("ref", f"A1:{column}{max(self.rows)}")
        sheet_name = self.name.replace("'", "''")
        return f"'{sheet_name}'!${column}$2:${column}${len(values) + 1}"

    def package(self, workbook):
        destination = io.BytesIO()
        with ZipFile(destination, "w") as archive:
            for member in workbook.infolist():
                content = (
                    _xml(self.content)
                    if member.filename == self.member
                    else workbook.read(member)
                )
                archive.writestr(member, content)

        return destination.getvalue()


def _numeric_reference(parent, formula, values):
    reference = _add(parent, "c:numRef")
    _add(reference, "c:f", formula)
    cache = _add(reference, "c:numCache")
    _add(cache, "c:formatCode", "General")
    _add(cache, "c:ptCount", val=str(len(values)))
    for index, value in enumerate(values):
        _add(_add(cache, "c:pt", idx=str(index)), "c:v", format(value, ".15g"))


def _line(parent, color, line, width):
    stroke = _add(parent, "a:ln", w=str(width))
    if not line:
        _add(stroke, "a:noFill")
    else:
        _add(_add(stroke, "a:solidFill"), "a:srgbClr", val=color)
        _add(stroke, "a:prstDash", val=line)


def _marker(parent, marker, color, size):
    node = _add(parent, "c:marker")
    _add(node, "c:symbol", val=marker)
    if marker != "none":
        _add(node, "c:size", val=str(size))
        shape = _add(node, "c:spPr")
        _add(_add(shape, "a:solidFill"), "a:srgbClr", val=color)
        _line(shape, color, "solid", 8000)


def _error_bars(series_element, row, worksheet, distances):
    bars = _add(series_element, "c:errBars")
    _add(bars, "c:errDir", val="y")
    _add(bars, "c:errBarType", val="both")
    _add(bars, "c:errValType", val="cust")
    _add(bars, "c:noEndCap", val="0")
    for side, values in distances.items():
        formula = worksheet.append(f"{row['name']} {side} range", values)
        _numeric_reference(_add(bars, f"c:{side}"), formula, values)

    _line(_add(bars, "c:spPr"), row["color"].lstrip("#"), "solid", 12500)


def _series(container, worksheet, row, index, category, scatter):
    element = ET.Element(_tag("c:ser"))
    _add(element, "c:idx", val=str(index))
    _add(element, "c:order", val=str(index))
    _add(_add(element, "c:tx"), "c:v", row["name"])
    color = row["color"].lstrip("#")
    _line(_add(element, "c:spPr"), color, row.get("line"), 24000)
    marker = row["marker"]
    size = 5 if row.get("small") else 8
    marked = row.get("marker_indices")
    _marker(element, marker if marked is None else "none", color, size)

    if marked is not None:
        for point_index in marked:
            point = _add(element, "c:dPt")
            _add(point, "c:idx", val=str(point_index))
            _marker(point, marker, color, size)

    if distances := error_distances(row):
        _error_bars(element, row, worksheet, distances)

    if scatter:
        positions = row["xValues"]
        formula = worksheet.append(f"{row['name']} X", positions)
        _numeric_reference(_add(element, "c:xVal"), formula, positions)
    else:
        element.append(deepcopy(category))

    values = row["values"]
    formula = worksheet.append(row["name"], values)
    _numeric_reference(_add(element, "c:yVal" if scatter else "c:val"), formula, values)
    _add(element, "c:smooth", val="0")
    container.insert(index + 2, element)


def _chart_parts(original, workbook, spec, identifier):
    chart = ET.fromstring(original)
    plot = chart.find("c:chart/c:plotArea", NS)
    container = plot.find("c:scatterChart", NS)
    scatter = container is not None
    if not scatter:
        container = plot.find("c:lineChart", NS)

    old_series = container.findall("c:ser", NS)
    category = old_series[0].find("c:cat", NS)
    for element in old_series:
        container.remove(element)

    worksheet = ChartWorksheet(workbook)
    for index, row in enumerate(spec["series"]):
        _series(container, worksheet, row, index, category, scatter)

    chart_node = chart.find("c:chart", NS)
    blanks = chart_node.find("c:dispBlanksAs", NS)
    if blanks is None:
        blanks = _add(chart_node, "c:dispBlanksAs")
    blanks.set("val", "gap")

    if identifier in {"F05", "F06"}:
        for axis in plot.findall("c:valAx", NS):
            if axis.find("c:axPos", NS).get("val") == "b":
                axis.find("c:scaling/c:max", NS).set("val", "6.5")

    legend = chart.find("c:chart/c:legend", NS)
    if legend is not None:
        for entry in legend.findall("c:legendEntry", NS):
            legend.remove(entry)
        hidden = {
            "F01": {"AF02 median", "AF03 median"},
            "F05": {"Range across draws"},
            "F06": {"Range across draws"},
            "N02": {"R1", "R2", "R3"},
        }.get(identifier, set())
        for index, row in enumerate(spec["series"]):
            if row["name"] in hidden:
                entry = ET.Element(_tag("c:legendEntry"))
                _add(entry, "c:idx", val=str(index))
                _add(entry, "c:delete", val="1")
                legend.insert(1, entry)

    return _xml(chart), worksheet.package(workbook)


def _shape_text(shape):
    return " ".join(text.text or "" for text in shape.findall(".//a:t", NS))


def _replace_text(shape, text):
    runs = shape.findall(".//a:t", NS)
    runs[0].text = text
    for run in runs[1:]:
        run.text = ""


SLIDE_TEXT = {
    "C06": {
        "Circles identify A, triangles B": "Dashed blue A and solid orange B show medians. Whiskers span the observed min–max. The dotted line marks ideal scaling.",
    },
    "N01": {
        "All 18 paired speedups": "Dots show median paired speedups and whiskers span the observed min–max. All 18 paired speedups exceed one, spanning 1.43–1.71×.",
    },
    "N02": {
        "Negative I": "Dots show medians and whiskers span the observed min–max. Small dots show the three natural-workload pairs, which fall on both sides of zero.",
    },
    "F01": {
        "Three natural draws;": "Three natural draws. Lines connect medians within each draw. Whiskers show observed min–max and small dots show individual runs.",
    },
    "F02": {
        "Whole-job throughput": "Dashed blue A, solid orange B. Dots show medians and whiskers span the observed min–max of three runs.",
    },
    "B01": {
        "Complete-job rates. Blue:": "Solid blue short batches and dashed orange longer chunks. Dots show medians and whiskers span observed min–max.",
    },
    "Q01": {
        "Same 500 reports;": "Same 500 reports. Solid blue short batches and dashed orange longer chunks. Dots show medians and whiskers span observed min–max.",
    },
    "P01": {
        "Condition medians.": "Medians and observed min–max across three runs. Speedup uses each model’s scalar baseline from the same repetition.",
    },
    "S01": {
        "Separate size family,": "Large dots show medians and whiskers span observed min–max. Small markers show individual pairs.",
    },
    "S02A": {
        "Reduced weak scaling:": "16 reports and 162,752 source tokens per GPU. Dots show medians and whiskers span min–max.",
    },
    "Vlow": {
        "A/1 means": "A/1 means policy A with one GPU. Dots show all 54 scalar runs and whiskers span the observed min–max. Zero is each condition’s median.",
    },
    "Vcontrols": {
        "The two variation slides": "The two slides retain all 84 runs. Dots show each run and whiskers span the observed min–max. Zero marks each condition’s median.",
    },
    "H01": {
        "All 27 accepted timings;": "Dots show medians and whiskers span the observed min–max of the 27 accepted runs. Width two ends at 12,288 tokens.",
    },
    "H02": {
        "Paired complete-job speedup =": "Width-one time divided by width-two time within each pair. Dots show medians and whiskers span observed min–max.",
    },
    "I01": {
        "Source tokens per chunk ×": "Source tokens per chunk × requested batch width. Dots show medians and whiskers span the observed min–max of the nine timings.",
    },
    "I02": {
        "Each ratio divides": "Same-repetition time ratios. Dots show medians and whiskers span observed min–max.",
    },
    "F05": {
        "63 declared pairs:": "One point per draw and contrast. Horizontal-axis labels show K for A→B, or the K change within one policy.",
        "Each condition repeats": "Each condition repeats identical text and scores. Whiskers span the observed range across draws.",
    },
    "F07": {
        "All 54 native-task observations": "All 54 native-task observations. Large markers show medians and whiskers span observed min–max.",
    },
    "B03": {
        "One GPU; two reports": "One GPU and two reports in flight. Dots show medians of three runs and whiskers span observed min–max.",
    },
    "Q03": {
        "1,024-token cohort.": "Dots show medians of three runs and whiskers span observed min–max. Blue shows short batches and orange shows longer scalar chunks.",
    },
}

SHAPE_NOTES = {
    "Every point is retained; no failed task or missing call was found.": "All nine timings are retained in the workbook. No failed task or missing call was found.",
    "Small horizontal offsets separate repetitions within a setting and do not encode measurements.": "Each marker shows the median and whiskers span the observed minimum and maximum.",
}


def _updated_notes(archive, slide, identifiers):
    if {"I01", "I02"}.intersection(identifiers):
        replacements = SHAPE_NOTES
    elif "F02" in identifiers:
        replacements = {
            "Horizontal offsets only separate observations.": "Horizontal offsets separate the two placement policies.",
        }
    elif "F05" in identifiers:
        replacements = {
            "Horizontal offsets only separate observations.": "Three draw markers and the observed range appear at each contrast.",
        }
    else:
        return {}

    relationships = ET.fromstring(archive.read(_relationships_path(slide)))
    notes = next(
        (
            item
            for item in relationships
            if item.get("Type", "").endswith("/notesSlide")
        ),
        None,
    )
    if notes is None:
        return {}

    member = _related_member(archive, slide, notes.get("Id"))
    document = ET.fromstring(archive.read(member))
    changed = False
    for node in document.findall(".//a:t", NS):
        original = node.text or ""
        value = original
        for old, new in replacements.items():
            value = value.replace(old, new)

        if value != original:
            node.text = value
            changed = True

    return {member: _xml(document)} if changed else {}


def _quality_labels(tree, labels):
    values = ("A→B 3", "A→B 12", "A→B 48", "A 3→12", "A 3→48", "B 3→12", "B 3→48")
    identifiers = [int(node.get("id")) for node in tree.findall(".//p:cNvPr", NS)]
    identifier = max(identifiers)
    for start, left_inset in ((0, 34), (5, 38)):
        previous = labels[start : start + 5]
        first = int(previous[0].find("p:spPr/a:xfrm/a:off", NS).get("x"))
        end = previous[-1].find("p:spPr/a:xfrm", NS)
        width = (
            int(end.find("a:off", NS).get("x"))
            - first
            + int(end.find("a:ext", NS).get("cx"))
        )
        # The plot starts inside the frame after the vertical title and ticks.
        first += left_inset * 9525
        width += (9 - left_inset) * 9525
        index = list(tree).index(previous[0])
        for shape in previous:
            tree.remove(shape)

        for offset, value in enumerate(values):
            shape = deepcopy(previous[0])
            identifier += 1
            shape.find("p:nvSpPr/p:cNvPr", NS).set("id", str(identifier))
            position = shape.find("p:spPr/a:xfrm", NS)
            position.find("a:off", NS).set("x", str(first + offset * width // 7))
            position.find("a:ext", NS).set("cx", str(width // 7))
            for style in shape.findall(".//a:rPr", NS):
                style.set("sz", "1050")
            _replace_text(shape, value)
            tree.insert(index + offset, shape)


def _slide_content(content, identifiers):
    replacements = {
        prefix: updated
        for identifier in identifiers
        for prefix, updated in SLIDE_TEXT.get(identifier, {}).items()
    }
    if not replacements:
        return None

    slide = ET.fromstring(content)
    tree = slide.find("p:cSld/p:spTree", NS)
    changed = False
    quality_labels = []
    for shape in tree.findall("p:sp", NS):
        name = shape.find("p:nvSpPr/p:cNvPr", NS).get("name")
        text = _shape_text(shape)
        for prefix, updated in replacements.items():
            if text.startswith(prefix):
                _replace_text(shape, updated)
                changed = True
                break

        if "F02" in identifiers and (
            name.startswith("af-policy-legend-") or re.fullmatch(r"[AB] R[1-3]", text)
        ):
            tree.remove(shape)
            changed = True
        if "C06" in identifiers and re.fullmatch(r"[●▲]\s+R[123]", text):
            tree.remove(shape)
            changed = True
        if (
            "F05" in identifiers
            and name == "af-caption"
            and (text == "A → B" or re.fullmatch(r"[AB]: K3 → K(?:12|48)", text))
        ):
            quality_labels.append(shape)

    if quality_labels:
        if len(quality_labels) != 10:
            raise ValueError(
                "AF quality chart's five original labels could not be located"
            )
        _quality_labels(tree, quality_labels)
        changed = True

    return _xml(slide) if changed else None


def _same_values(element, field, expected):
    values = [
        float(point.text) for point in element.findall(f"c:{field}/.//c:pt/c:v", NS)
    ]
    return values == [float(format(value, ".15g")) for value in expected]


def _has_display(content, spec):
    chart = ET.fromstring(content)
    series = chart.findall(".//c:ser", NS)
    if len(series) != len(spec["series"]):
        return False

    for element, row in zip(series, spec["series"], strict=True):
        if element.findtext("c:tx/c:v", namespaces=NS) != row["name"]:
            return False

        scatter = "xValues" in row
        if scatter and not _same_values(element, "xVal", row["xValues"]):
            return False
        if not _same_values(element, "yVal" if scatter else "val", row["values"]):
            return False

        errors = error_distances(row)
        bars = element.findall("c:errBars", NS)
        if len(bars) != bool(errors):
            return False
        if errors and any(
            not _same_values(bars[0], side, values) for side, values in errors.items()
        ):
            return False

    return True


def apply_native_chart_design(source, output, manifest, chart_data, af_data):
    """Copy every package part except the targeted charts, workbooks and captions."""
    if output.exists():
        raise FileExistsError(output)

    changes = {}
    updated = 0
    with ZipFile(source) as archive:
        for slide in manifest["slides"]:
            number, identifiers = slide["number"], slide["charts"]
            for member, identifier in zip(
                _charts(archive, number), identifiers, strict=True
            ):
                spec = display_chart(
                    identifier, chart_data["charts"][identifier], af_data
                )
                if spec is None:
                    continue

                original = archive.read(member)
                if _has_display(original, spec):
                    continue

                external = ET.fromstring(original).find("c:externalData", NS)
                target = _related_member(
                    archive,
                    member,
                    external.get(f"{{{RELATIONSHIP}}}id"),
                )
                with ZipFile(io.BytesIO(archive.read(target))) as workbook:
                    changes[member], changes[target] = _chart_parts(
                        original,
                        workbook,
                        spec,
                        identifier,
                    )
                updated += 1

            member = f"ppt/slides/slide{number}.xml"
            content = _slide_content(archive.read(member), identifiers)
            if content is not None:
                changes[member] = content
            changes.update(_updated_notes(archive, member, identifiers))

        with ZipFile(output, "x") as destination:
            for member in archive.infolist():
                data = changes.get(member.filename)
                if data is None:
                    data = archive.read(member)
                destination.writestr(member, data)

    return updated


def read_chart_design_inputs(root, manifest):
    from .validation import updated_slide_data

    return (
        json.loads(manifest.read_text()),
        updated_slide_data(root),
        json.loads((root / "docs/report/data/af_data.json").read_text()),
    )
