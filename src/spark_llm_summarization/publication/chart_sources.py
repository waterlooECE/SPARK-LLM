"""Preserve original native chart parts when an imported deck loses workbooks."""

from copy import deepcopy
from dataclasses import dataclass
import io
import posixpath
from pathlib import Path
import xml.etree.ElementTree as ET
from xml.parsers import expat
from zipfile import ZipFile


CHART = "http://schemas.openxmlformats.org/drawingml/2006/chart"
RELATIONSHIP = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
CONTENT_TYPE = "http://schemas.openxmlformats.org/package/2006/content-types"


@dataclass
class _XmlNode:
    """Locate visual nodes without reserializing original chart data."""

    tag: str
    parent: int | None
    start: int
    opening_end: int
    end: int = 0


def _tag_end(content: bytes, start: int) -> int:
    quote = None
    for position in range(start, len(content)):
        character = content[position]
        if quote is None:
            if character in (34, 39):
                quote = character
            elif character == 62:
                return position + 1
        elif character == quote:
            quote = None

    raise ValueError("Incomplete XML tag in native chart")


def _xml_nodes(content: bytes) -> list[_XmlNode]:
    parser = expat.ParserCreate(namespace_separator="|")
    nodes = []
    stack = []

    def start(tag, _attributes):
        position = parser.CurrentByteIndex
        nodes.append(
            _XmlNode(
                tag, stack[-1] if stack else None, position, _tag_end(content, position)
            )
        )
        stack.append(len(nodes) - 1)

    def finish(_tag):
        node = nodes[stack.pop()]
        if content[node.opening_end - 2 : node.opening_end] == b"/>":
            node.end = node.opening_end
        else:
            node.end = _tag_end(content, parser.CurrentByteIndex)

    parser.StartElementHandler = start
    parser.EndElementHandler = finish
    parser.Parse(content, True)
    return nodes


def _series_identity(series: ET.Element) -> tuple[str | None, str | None]:
    name = series.find(f"{{{CHART}}}tx/{{{CHART}}}v")
    if name is None:
        name = series.find(f"{{{CHART}}}tx/.//{{{CHART}}}pt/{{{CHART}}}v")
    order = series.find(f"{{{CHART}}}order")
    return (
        order.get("val") if order is not None else None,
        name.text if name is not None else None,
    )


def _visual_bytes(element: ET.Element) -> bytes:
    if any(
        attribute.startswith(f"{{{RELATIONSHIP}}}")
        for node in element.iter()
        for attribute in node.attrib
    ):
        raise ValueError("Candidate chart styling adds a relationship")

    copied = deepcopy(element)
    copied.tail = None
    return ET.tostring(copied, encoding="utf-8")


def _source_with_candidate_style(source: bytes, candidate: bytes) -> bytes:
    """Replace only series paint/markers and legend while keeping data bytes."""
    original = ET.fromstring(source)
    edited = ET.fromstring(candidate)
    original_series = original.findall(f".//{{{CHART}}}ser")
    edited_series = edited.findall(f".//{{{CHART}}}ser")
    if len(original_series) != len(edited_series) or any(
        _series_identity(old) != _series_identity(new)
        or _series_identity(old)[1] is None
        for old, new in zip(original_series, edited_series, strict=True)
    ):
        raise ValueError("Candidate chart series order or names changed")

    nodes = _xml_nodes(source)
    series_nodes = [
        (index, node) for index, node in enumerate(nodes) if node.tag == f"{CHART}|ser"
    ]
    replacements = []
    for (index, series_node), edited_series_node in zip(
        series_nodes, edited_series, strict=True
    ):
        children = {node.tag: node for node in nodes if node.parent == index}
        for priority, name in enumerate(("spPr", "marker")):
            old = children.get(f"{CHART}|{name}")
            new = edited_series_node.find(f"{{{CHART}}}{name}")
            value = _visual_bytes(new) if new is not None else b""
            if old is not None:
                replacements.append((old.start, old.end, priority, value))
            elif new is not None:
                predecessors = ("idx", "order", "tx")
                if name == "marker":
                    predecessors += ("spPr", "invertIfNegative")
                position = max(
                    [series_node.opening_end]
                    + [
                        children[f"{CHART}|{tag}"].end
                        for tag in predecessors
                        if f"{CHART}|{tag}" in children
                    ]
                )
                replacements.append((position, position, priority, value))

    chart_index = next(
        index for index, node in enumerate(nodes) if node.tag == f"{CHART}|chart"
    )
    chart_children = {node.tag: node for node in nodes if node.parent == chart_index}
    old_legend = chart_children.get(f"{CHART}|legend")
    new_legend = edited.find(f"{{{CHART}}}chart/{{{CHART}}}legend")
    legend_bytes = _visual_bytes(new_legend) if new_legend is not None else b""
    if old_legend is not None:
        replacements.append((old_legend.start, old_legend.end, 0, legend_bytes))
    elif new_legend is not None:
        position = chart_children[f"{CHART}|plotArea"].end
        replacements.append((position, position, 0, legend_bytes))

    for start, end, _priority, value in sorted(replacements, reverse=True):
        source = source[:start] + value + source[end:]
    return source


def _relationships_path(member: str) -> str:
    directory, name = posixpath.split(member)
    return f"{directory}/_rels/{name}.rels"


def _charts(archive: ZipFile, slide: int) -> list[str]:
    member = f"ppt/slides/slide{slide}.xml"
    document = ET.fromstring(archive.read(member))
    relationships = ET.fromstring(archive.read(_relationships_path(member)))
    targets = {item.get("Id"): item.get("Target") for item in relationships}
    return [
        posixpath.normpath(
            posixpath.join("ppt/slides", targets[item.get(f"{{{RELATIONSHIP}}}id")])
        ).lstrip("/")
        for item in document.findall(f".//{{{CHART}}}chart")
    ]


def _series_values(content: bytes) -> list:
    document = ET.fromstring(content)
    result = []
    for series in document.findall(f".//{{{CHART}}}ser"):
        values = []
        for field in ("tx", "cat", "val", "xVal", "yVal"):
            nodes = series.findall(f"{{{CHART}}}{field}/.//{{{CHART}}}pt/{{{CHART}}}v")
            cache_values = [node.text for node in nodes]
            if field in {"val", "xVal", "yVal"}:
                cache_values = [float(value) for value in cache_values]
            values.append((field, cache_values))
        result.append(values)
    return result


def preserve_chart_sources(
    source: Path,
    candidate: Path,
    output: Path,
    slide_order: list[int],
    *,
    candidate_style_slides: list[int] | None = None,
) -> dict:
    """Restore exact chart XML and workbook bytes after an import/export round trip.

    The order maps candidate slides to one-based source slides. Additional text
    slides use a number beyond the source count and must have no charts. Zero
    explicitly marks a newly authored slide whose charts have no source parts.
    Reject changed source-chart values instead of replacing an intentional edit.
    Optional candidate-style slides retain only series paint/markers and legend
    from the candidate, after matching series names and order. Their original
    data, formulas, references and workbook bytes remain unchanged.
    """
    output = Path(output)
    if output.exists() or output.is_symlink():
        raise FileExistsError("Preserved-chart output must be a new file")

    style_slides = set(candidate_style_slides or [])
    if any(
        type(number) is not int or not 1 <= number <= len(slide_order)
        for number in style_slides
    ):
        raise ValueError(
            "Candidate-style slides must be valid destination slide numbers"
        )

    replacements = {}
    restored_charts = 0
    styled_charts = 0
    with ZipFile(source) as original, ZipFile(candidate) as edited:
        source_names = set(original.namelist())
        for destination, source_slide in enumerate(slide_order, 1):
            if source_slide == 0:
                if destination in style_slides:
                    raise ValueError(
                        "Candidate styling requires original source charts"
                    )
                continue

            current = _charts(edited, destination)
            source_member = f"ppt/slides/slide{source_slide}.xml"
            expected = (
                _charts(original, source_slide) if source_member in source_names else []
            )
            if len(current) != len(expected):
                raise ValueError(
                    f"Chart count changed on candidate slide {destination}"
                )
            if destination in style_slides and not current:
                raise ValueError("Candidate-style slide contains no source charts")

            for old, new in zip(expected, current, strict=True):
                old_bytes = original.read(old)
                new_bytes = edited.read(new)
                if _series_values(old_bytes) != _series_values(new_bytes):
                    raise ValueError(
                        f"Chart values changed on candidate slide {destination}"
                    )
                relationships = _relationships_path(old)
                relationship_bytes = original.read(relationships)
                if destination in style_slides:
                    replacements[new] = _source_with_candidate_style(
                        old_bytes, new_bytes
                    )
                    styled_charts += 1
                else:
                    replacements[new] = old_bytes
                relationship_document = ET.fromstring(relationship_bytes)
                for relationship in relationship_document:
                    target = relationship.get("Target", "")
                    member = posixpath.normpath(
                        posixpath.join(posixpath.dirname(old), target)
                    )
                    if (
                        relationship.get("TargetMode") == "External"
                        or not member.startswith("ppt/embeddings/")
                        or not member.endswith(".xlsx")
                    ):
                        raise ValueError("Unsupported original chart dependency")
                    replacements[member] = original.read(member)
                    if posixpath.dirname(old) != posixpath.dirname(new):
                        relationship.set(
                            "Target", posixpath.relpath(member, posixpath.dirname(new))
                        )

                if posixpath.dirname(old) != posixpath.dirname(new):
                    ET.register_namespace(
                        "",
                        "http://schemas.openxmlformats.org/package/2006/relationships",
                    )
                    relationship_bytes = ET.tostring(relationship_document)

                replacements[_relationships_path(new)] = relationship_bytes
                restored_charts += 1

        types_member = "[Content_Types].xml"
        types = ET.fromstring(edited.read(types_member))
        existing = {
            item.get("Extension") for item in types if item.tag.endswith("Default")
        }
        for item in ET.fromstring(original.read(types_member)):
            if (
                item.tag == f"{{{CONTENT_TYPE}}}Default"
                and item.get("Extension") == "xlsx"
            ):
                if "xlsx" not in existing:
                    types.append(item)
        ET.register_namespace("", CONTENT_TYPE)
        replacements[types_member] = ET.tostring(
            types, encoding="utf-8", xml_declaration=True
        )

        buffer = io.BytesIO()
        with ZipFile(buffer, "w") as saved:
            for member in edited.infolist():
                saved.writestr(
                    member, replacements.pop(member.filename, edited.read(member))
                )
            for name, content in replacements.items():
                saved.writestr(name, content)

    with output.open("xb") as stream:
        stream.write(buffer.getvalue())
    result = {"restored_charts": restored_charts}
    if style_slides:
        result["styled_charts"] = styled_charts
    return result


def prepare_excel_chart_caches(source: Path, output: Path) -> int:
    """Write 15-digit numeric caches while preserving source workbooks and formulas.

    Excel worksheets retain 15 significant digits. Imported PowerPoint caches can
    contain binary floating-point tails beyond that precision. This operation
    changes only numeric cache text; publication checks still compare the result
    with the full-precision evidence and referenced worksheet cells.
    """
    if output.exists():
        raise FileExistsError("Excel-compatible chart output must be a new file")

    changes = 0
    buffer = io.BytesIO()
    with ZipFile(source) as archive, ZipFile(buffer, "w") as saved:
        for member in archive.infolist():
            content = archive.read(member)
            if "/charts/" in member.filename and member.filename.endswith(".xml"):
                nodes = _xml_nodes(content)
                replacements = []
                for node in nodes:
                    if node.tag != f"{CHART}|v" or node.parent is None:
                        continue

                    point = nodes[node.parent]
                    if point.parent is None or nodes[point.parent].tag not in {
                        f"{CHART}|numCache",
                        f"{CHART}|numLit",
                    }:
                        continue

                    end = content.index(b"<", node.opening_end, node.end)
                    original = content[node.opening_end : end]
                    encoded = f"{float(original):.15g}".encode("ascii")
                    if encoded != original:
                        replacements.append((node.opening_end, end, encoded))

                for start, end, encoded in reversed(replacements):
                    content = content[:start] + encoded + content[end:]
                changes += len(replacements)

            saved.writestr(member, content)

    with output.open("xb") as stream:
        stream.write(buffer.getvalue())
    return changes
