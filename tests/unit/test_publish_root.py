"""docs/ is the GitHub Pages publish root of a PUBLIC repo: everything in it is served verbatim.

Content not meant to be public has reached it three times. A new file under docs/ must therefore be listed here on purpose, after reading it.
"""
import re
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]

PUBLISHED_DOCS = {
    "docs/BASE_COLLECTOR_ARCHITECTURE.md",
    "docs/CARBON_GAS_PRICE_PROXIES.md",
    "docs/CI_CD_SETUP.md",
    "docs/DASHBOARD_SETUP.md",
    "docs/DATA_COLLECTION_OVERVIEW.md",
    "docs/TENNET_STATUS.md",
    "docs/WEATHER_LOCATION_STRATEGY.md",
    "docs/decisions/ADR-001-time-resolution-strategy.md",
    "docs/decisions/README.md",
}
FEED = re.compile(r"docs/[a-z_]+\.json")

# Shapes of the keys this project uses: Google, UUID (ENTSO-E), 32-hex (OpenWeather).
KEY_SHAPE = re.compile(
    r"AIza[0-9A-Za-z_-]{35}"
    r"|\b[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\b"
    r"|=\s*['\"]?[0-9a-f]{32}\b"  # assignment only: bare 32-hex is a shape hash
)


def tracked(*patterns):
    out = subprocess.run(["git", "ls-files", "-z", *patterns], cwd=REPO,
                         capture_output=True, text=True, check=True).stdout
    return [f for f in out.split("\0") if f and (REPO / f).exists()]


def unlisted(files):
    return [f for f in files if f not in PUBLISHED_DOCS and not FEED.fullmatch(f)]


def test_docs_holds_only_files_meant_to_be_public():
    files = tracked("docs")
    assert len(files) > len(PUBLISHED_DOCS), "git ls-files found too little to judge"
    assert unlisted(files) == []


def test_published_docs_list_has_no_stale_entries():
    assert PUBLISHED_DOCS <= set(tracked("docs"))


def test_no_key_shaped_string_in_prose():
    files = tracked("*.md")
    assert len(files) > 20, "git ls-files found too little to judge"
    hits = [f for f in files if KEY_SHAPE.search((REPO / f).read_text(encoding="utf-8"))]
    assert hits == []


def test_the_checks_can_fail():
    assert unlisted(["docs/notes.md", "docs/run.log", "docs/archive/x.json"]) == [
        "docs/notes.md", "docs/run.log", "docs/archive/x.json"]
    assert KEY_SHAPE.search("google = AIza" + "x" * 35)
    assert KEY_SHAPE.search("openweather = " + "0a" * 16)
    assert KEY_SHAPE.search("entsoe = 01234567-89ab-cdef-0123-456789abcdef")
