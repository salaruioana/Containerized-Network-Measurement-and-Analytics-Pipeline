"""Build report.pdf from docs/report/report.md and the files it includes.

    pip install markdown
    python docs/report/build_report.py          # writes a print-ready HTML file, then:
        open it in Chrome or Edge → Print → "Save as PDF", A4, margins "Default",
        "Background graphics" on, "Headers and footers" off → save as report.pdf in Assignment2/

    python docs/report/build_report.py --pdf    # writes report.pdf directly
        (needs: pip install playwright && playwright install chromium)

A line `<!-- include: <path> -->` in report.md is replaced by that file, path relative to
report.md. The file's `#` title is dropped and its headings are shifted under the heading of the
slot; `part=N` takes only its N-th `##` section. Missing files and open chapters are listed on
every build. The HTML is generated outside the repository with the images embedded.
"""

from __future__ import annotations

import base64
import mimetypes
import re
import sys
import tempfile
from pathlib import Path

import markdown

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]

INCLUDE = re.compile(r"^<!-- include: (?P<path>\S+)(?: part=(?P<part>\d+))? -->\s*$")
HEADING = re.compile(r"^(#{1,6})(\s.*)$")
FENCE = re.compile(r"^\s*(```|~~~)")
IMAGE = re.compile(r"!\[([^\]]*)\]\((?!https?:|data:)([^)\s]+)\)")
OPEN = "> **Open"

CSS = """
@page { size: A4; margin: 15mm 16mm;
        @bottom-center { content: counter(page) " / " counter(pages); font: 8pt "Liberation Sans", Arial, sans-serif; color: #777; } }
html { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
body { font-family: "Liberation Sans", Arial, Helvetica, sans-serif; font-size: 9.6pt; line-height: 1.36; color: #1d1d1f; margin: 0; }
h1 { font-size: 16pt; margin: 0 0 2pt; }
h1 + p { font-size: 10.5pt; margin-bottom: 6pt; }
h1 + p + table { width: auto; }
h1 + p + table td, h1 + p + table th { border: none; padding: 0.5pt 10pt 0.5pt 0; font-size: 9pt; background: none; }
h1 + p + table + p { font-size: 8.4pt; color: #444; }
h2 { font-size: 12pt; margin: 9pt 0 4pt; padding-bottom: 2pt; border-bottom: 1px solid #c9d3e3; color: #0b1f44; break-after: avoid; }
h3 { font-size: 10pt; margin: 7pt 0 2pt; color: #0b1f44; break-after: avoid; }
h4, h5, h6 { font-size: 9.6pt; margin: 6pt 0 2pt; color: #0b1f44; break-after: avoid; }
p { margin: 0 0 4pt; }
ul { margin: 0 0 4pt; padding-left: 14pt; }
li { margin: 0 0 2pt; }
blockquote { margin: 4pt 0; padding: 2pt 6pt; border-left: 3px solid #e0a800; background: #fff8e1; }
code { font-family: "Liberation Mono", Consolas, "Courier New", monospace; font-size: 8.4pt; background: #f1f3f6; padding: 0 2px; border-radius: 2px; }
table { border-collapse: collapse; width: 100%; margin: 3pt 0 2pt; font-size: 8.4pt; line-height: 1.3; }
th, td { border: 1px solid #d3d8e0; padding: 2.2pt 4pt; vertical-align: top; text-align: left; }
th { background: #eef2f8; }
tr { break-inside: avoid; }
td code, th code { font-size: 7.8pt; background: none; padding: 0; }
pre { font-family: "Liberation Mono", Consolas, "Courier New", monospace; font-size: 6.9pt; line-height: 1.26; background: #f6f7f9;
      border: 1px solid #e1e4ea; border-radius: 3px; padding: 4pt 5pt; margin: 5pt 0 2pt; white-space: pre-wrap; word-break: break-all;
      break-inside: avoid; }
pre code { font-size: inherit; background: none; padding: 0; }
p img { width: 100%; display: block; border: 1px solid #e1e4ea; margin-top: 4pt; }
p.caption { font-size: 8.2pt; color: #444; margin: 2pt 0 7pt; break-before: avoid; }
p.caption strong { color: #1d1d1f; }
"""


def headings(lines: list[str]) -> list[tuple[int, int]]:
    """(line index, level) of every heading outside fenced code."""
    found, fenced = [], False
    for index, line in enumerate(lines):
        if FENCE.match(line):
            fenced = not fenced
        elif not fenced and (match := HEADING.match(line)):
            found.append((index, len(match.group(1))))
    return found


def select(lines: list[str], part: int | None) -> tuple[list[str], int]:
    """Drop the title, optionally keep one `##` section; return the lines and their top level."""
    found = headings(lines)
    if not found:
        return lines, 1
    title_level = min(level for _, level in found)
    title = next(index for index, level in found if level == title_level)
    sections = [(index, level) for index, level in found if index > title]
    if part is None:
        return lines[title + 1 :], title_level + 1
    starts = [index for index, level in sections if level == title_level + 1]
    if not 1 <= part <= len(starts):
        raise ValueError(f"part={part} not found, the file has {len(starts)} sections")
    start = starts[part - 1]
    end = next((index for index, level in sections if index > start and level <= title_level + 1), len(lines))
    return lines[start:end], title_level + 1


def shift(lines: list[str], base: int, target: int) -> list[str]:
    """Move headings so that level `base` becomes level `target`."""
    out = list(lines)
    for index, level in headings(lines):
        new_level = min(6, max(1, level - base + target))
        out[index] = "#" * new_level + HEADING.match(lines[index]).group(2)
    return out


def include(path: Path, part: int | None, level: int) -> list[str]:
    lines = path.read_text(encoding="utf-8").splitlines()
    body, base = select(lines, part)
    body = [IMAGE.sub(lambda m: f"![{m.group(1)}]({(path.parent / m.group(2)).resolve().as_posix()})", line) for line in body]
    return shift(body, base, level + 1)


def assemble(warnings: list[str]) -> str:
    lines = (HERE / "report.md").read_text(encoding="utf-8").splitlines()
    out, level, chapter, fenced = [], 1, "", False
    for line in lines:
        if FENCE.match(line):
            fenced = not fenced
        if not fenced and (match := HEADING.match(line)):
            level, chapter = len(match.group(1)), match.group(2).strip()
        if not fenced and line.startswith(OPEN):
            warnings.append(f"open: {chapter}")
        match = None if fenced else INCLUDE.match(line)
        if not match:
            out.append(line)
            continue
        path = (HERE / match.group("path")).resolve()
        part = int(match.group("part")) if match.group("part") else None
        name = path.relative_to(ROOT).as_posix()
        if not path.is_file():
            warnings.append(f"missing: {name}")
            out += ["", f"> **Missing:** `{name}`", ""]
            continue
        out += ["", *include(path, part, level), ""]
    return "\n".join(out) + "\n"


def embed_images(html: str) -> str:
    def inline(match: re.Match) -> str:
        source = Path(match.group(1))
        path = source if source.is_absolute() else HERE / source
        mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        data = base64.b64encode(path.read_bytes()).decode()
        return f'src="data:{mime};base64,{data}"'

    return re.sub(r'src="(?!data:|https?:)([^"]+)"', inline, html)


def build_html(source: str) -> str:
    body = markdown.markdown(source, extensions=["tables", "fenced_code", "sane_lists"])
    body = re.sub(r"<p><strong>(Fig\.|Table) ", r'<p class="caption"><strong>\1 ', body)
    return (
        '<!doctype html><html lang="en"><head><meta charset="utf-8">'
        f"<title>Report – Group 05</title><style>{CSS}</style></head><body>{embed_images(body)}</body></html>"
    )


def main() -> None:
    warnings: list[str] = []
    html_path = Path(tempfile.gettempdir()) / "group05-a2-report.html"
    html_path.write_text(build_html(assemble(warnings)), encoding="utf-8")
    for warning in warnings:
        print(f"  {warning}")
    if "--pdf" not in sys.argv:
        print(f"Open {html_path} in Chrome or Edge and print it to {ROOT / 'report.pdf'} (see the docstring).")
        return

    from playwright.sync_api import sync_playwright

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.goto(html_path.as_uri())
        page.pdf(path=str(ROOT / "report.pdf"), prefer_css_page_size=True, print_background=True)
        browser.close()
    print(f"Wrote {ROOT / 'report.pdf'}")


if __name__ == "__main__":
    main()
