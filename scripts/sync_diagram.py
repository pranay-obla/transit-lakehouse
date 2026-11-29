"""Keep the architecture diagram's copies from drifting.

`site/architecture.svg` is the source. Three things derive from it:

  site/index.html      inlined, so it follows the page's theme tokens
                       rather than its own (an <img> cannot)
  docs/architecture.svg  for the README, where it adapts to the reader's
                       GitHub theme on its own
  docs/architecture.png  for anywhere SVG is not rendered

Hand-copying those is how a diagram ends up claiming "22 tests" on one
page and "23 tests" on another. This regenerates all three.

    python3 scripts/sync_diagram.py

The PNG step uses `qlmanage` and `sips`, which are macOS built-ins; on
other platforms it is skipped with a note rather than failing, since the
PNG is committed and only changes when the SVG does.
"""
from __future__ import annotations

import pathlib
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[1]
SRC = ROOT / "site" / "architecture.svg"
PAGE = ROOT / "site" / "index.html"
DOCS_SVG = ROOT / "docs" / "architecture.svg"
DOCS_PNG = ROOT / "docs" / "architecture.png"

START, END = "<!-- diagram:start -->", "<!-- diagram:end -->"
PNG_WIDTH = 2280


def inline_into_page(svg: str) -> bool:
    page = PAGE.read_text()
    if START not in page or END not in page:
        sys.exit(f"{PAGE} is missing the {START} / {END} markers")
    indented = "\n".join(("    " + ln if ln.strip() else ln) for ln in svg.splitlines())
    new = re.sub(
        re.escape(START) + r".*?" + re.escape(END),
        f"{START}\n{indented}\n    {END}",
        page,
        flags=re.S,
    )
    if new == page:
        return False
    PAGE.write_text(new)
    return True


def render_png(svg: str) -> str:
    """Rasterise with the light palette locked in.

    A PNG has no theme, so the dark media query has to go before
    rendering or the image comes out dark on whatever background the
    reader's Markdown viewer happens to use.
    """
    light = re.sub(r"\n    @media \(prefers-color-scheme: dark\) \{.*?\n    \}\n", "\n",
                   svg, flags=re.S)
    if "prefers-color-scheme" in light:
        return "skipped — could not strip the dark media query"
    if not all(shutil.which(t) for t in ("qlmanage", "sips")):
        return "skipped — qlmanage/sips not available (macOS only)"

    vb = re.search(r'viewBox="0 0 (\d+) (\d+)"', svg)
    if not vb:
        return "skipped — no viewBox to size the crop from"
    w, h = int(vb.group(1)), int(vb.group(2))
    # qlmanage always renders into a square and centres the artwork, so
    # the crop is the content height at the full width.
    crop_h = round(PNG_WIDTH * h / w)

    with tempfile.TemporaryDirectory() as tmp:
        tmpd = pathlib.Path(tmp)
        light_svg = tmpd / "light.svg"
        light_svg.write_text(light)
        subprocess.run(["qlmanage", "-t", "-s", str(PNG_WIDTH), "-o", str(tmpd), str(light_svg)],
                       check=True, capture_output=True)
        thumb = tmpd / "light.svg.png"
        if not thumb.exists():
            return "skipped — qlmanage produced no thumbnail"
        subprocess.run(["sips", "-c", str(crop_h), str(PNG_WIDTH), str(thumb),
                        "--out", str(DOCS_PNG)], check=True, capture_output=True)
    return f"{PNG_WIDTH}x{crop_h}"


def main() -> int:
    svg = SRC.read_text()
    print(f"  page    {'updated' if inline_into_page(svg) else 'already current'}")
    changed = not DOCS_SVG.exists() or DOCS_SVG.read_text() != svg
    DOCS_SVG.write_text(svg)
    print(f"  svg     {'updated' if changed else 'already current'}")
    print(f"  png     {render_png(svg)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
