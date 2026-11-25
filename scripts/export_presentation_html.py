"""Package the human PowerPoint as an offline browser deck and a PDF."""

import argparse
import json
import posixpath
import shutil
import subprocess
from base64 import b64encode
from html import escape
from pathlib import Path
from tempfile import TemporaryDirectory
from xml.etree import ElementTree
from zipfile import BadZipFile, ZipFile

ROOT = Path(__file__).resolve().parents[1]
DECK = ROOT / "docs/presentation/presentation-human.pptx"
TEMPLATE = Path(__file__).with_name("templates") / "presentation.html"
SLIDE_LONG_EDGE_PIXELS = 3840

P = "{http://schemas.openxmlformats.org/presentationml/2006/main}"
A = "{http://schemas.openxmlformats.org/drawingml/2006/main}"
R = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}"


def visible_slide_titles(deck: Path) -> list[str]:
    """Read titles in presentation order, excluding hidden slides."""
    with ZipFile(deck) as archive:
        presentation = ElementTree.fromstring(archive.read("ppt/presentation.xml"))
        relationships = ElementTree.fromstring(
            archive.read("ppt/_rels/presentation.xml.rels")
        )
        targets = {
            rel.attrib["Id"]: rel.attrib["Target"]
            for rel in relationships
            if rel.attrib["Type"].endswith("/slide")
            and rel.get("TargetMode") != "External"
        }
        titles = []

        for slide_id in presentation.findall(f"{P}sldIdLst/{P}sldId"):
            target = targets[slide_id.attrib[R + "id"]]
            part = target.lstrip("/") if target.startswith("/") else f"ppt/{target}"
            slide = ElementTree.fromstring(archive.read(posixpath.normpath(part)))
            if slide.get("show") in {"0", "false"}:
                continue

            title = f"Slide {len(titles) + 1}"
            for shape in slide.findall(f"{P}cSld/{P}spTree/{P}sp"):
                props = shape.find(f"{P}nvSpPr/{P}cNvPr")
                placeholder = shape.find(f"{P}nvSpPr/{P}nvPr/{P}ph")
                named_title = props is not None and props.get("name") == "slide-title"
                title_role = placeholder is not None and placeholder.get("type") in {
                    "title",
                    "ctrTitle",
                }
                if named_title or title_role:
                    text = " ".join(node.text or "" for node in shape.iter(A + "t"))
                    title = " ".join(text.split()) or title
                    break

            titles.append(title)

    return titles


def write_viewer(viewer: Path, titles: list[str], pages: list[Path]) -> None:
    """Embed every slide so the HTML can travel on its own."""
    options = []
    slides = []
    for index, (title, page) in enumerate(zip(titles, pages, strict=True), start=1):
        label = escape(title)
        image = b64encode(page.read_bytes()).decode("ascii")
        options.append(f"<option>{index}. {label}</option>")
        slides.append(
            f'<section class="slide" id="slide-{index}">'
            f'<img src="data:image/png;base64,{image}" alt="{label}" '
            'loading="lazy" decoding="async"></section>'
        )

    html = TEMPLATE.read_text(encoding="utf-8")
    html = html.replace("<!-- SLIDE_OPTIONS -->", "\n    ".join(options))
    html = html.replace("<!-- SLIDE_IMAGES -->", "\n  ".join(slides))
    (viewer / "index.html").write_text(html, encoding="utf-8")


def export_presentation(deck: Path, output: Path) -> None:
    """Render the deck and publish the folder only after all slides render."""
    for tool in ("soffice", "pdftoppm"):
        if not shutil.which(tool):
            raise ValueError(f"{tool} is required to export the presentation")

    if output.exists() or output.is_symlink():
        raise FileExistsError(f"Output directory already exists: {output}")

    titles = visible_slide_titles(deck)
    if not titles:
        raise ValueError("The PowerPoint has no visible slides")

    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temporary:
        work = Path(temporary)
        viewer = work / "presentation"
        slides = work / "slides"
        slides.mkdir()
        viewer.mkdir()

        pdf_options = json.dumps(
            {"ExportHiddenSlides": {"type": "boolean", "value": "false"}}
        )
        subprocess.run(
            [
                "soffice",
                f"-env:UserInstallation={(work / 'profile').as_uri()}",
                "--headless",
                "--convert-to",
                f"pdf:impress_pdf_Export:{pdf_options}",
                "--outdir",
                str(work),
                str(deck),
            ],
            check=True,
        )
        converted = work / f"{deck.stem}.pdf"
        pdf = viewer / "presentation-human.pdf"
        converted.rename(pdf)

        subprocess.run(
            [
                "pdftoppm",
                "-png",
                "-scale-to",
                str(SLIDE_LONG_EDGE_PIXELS),
                str(pdf),
                str(slides / "slide"),
            ],
            check=True,
        )
        pages = sorted(
            slides.glob("slide-*.png"), key=lambda page: int(page.stem.split("-")[-1])
        )
        if len(pages) != len(titles):
            raise ValueError(
                f"Rendered {len(pages)} slides, expected {len(titles)} visible slides"
            )

        write_viewer(viewer, titles, pages)
        viewer.rename(output)

    print(f"Exported {len(titles)} slides to {output / 'index.html'}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--deck", type=Path, default=DECK)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    try:
        export_presentation(args.deck.resolve(strict=True), args.output.absolute())
    except (
        OSError,
        ValueError,
        KeyError,
        BadZipFile,
        ElementTree.ParseError,
        subprocess.CalledProcessError,
    ) as error:
        parser.exit(1, f"Presentation export failed: {error}\n")


if __name__ == "__main__":
    main()
