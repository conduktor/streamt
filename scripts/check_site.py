"""Verify a strict MkDocs build locally against the installed streamt CLI."""

from __future__ import annotations

import argparse
import json
import stat
import struct
import subprocess
import sys
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urldefrag, urljoin, urlsplit
from xml.etree import ElementTree
from zipfile import BadZipFile, ZipFile

BASE = "https://conduktor.github.io/streamt/"
BLOG = BASE + "blog/"
FEED = BASE + "feed.xml"
GUIDE = BASE + "getting-started/first-review/"
ZIP = "streamt-example.zip"
SCENARIOS = ("filter", "contract")


def require(ok: object, message: str) -> None:
    if not ok:
        raise ValueError(message)


def local(site: Path, url: str) -> Path:
    require(url.startswith(BASE), f"URL outside the Pages project: {url}")
    path = site / url.removeprefix(BASE)
    path = path / "index.html" if url.endswith("/") else path
    require(path.resolve().is_relative_to(site) and path.is_file(), f"Missing site file: {url}")
    require(path.stat().st_size, f"Empty site file: {url}")
    return path


class Page(HTMLParser):
    """Read the HTML a crawler sees, without executing JavaScript."""

    def __init__(self, site: Path, url: str) -> None:
        super().__init__()
        self.url = url
        self.links: set[str] = set()
        self.refs: set[str] = set()
        self.meta: dict[str, str] = {}
        self.ids: set[str] = set()
        self.toggles: set[str] = set()
        self.panel_text: dict[str, set[str]] = {}
        self.panel = self.panel_tag = ""
        self.panel_depth = 0
        self.headings: list[str] = []
        self.title = self.schema = self.capture = ""
        self.canonical = self.feed_url = self.starter = ""
        self.feed(local(site, url).read_text(encoding="utf-8"))
        self.close()

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        a = {k: v or "" for k, v in attrs}
        if "id" in a:
            self.ids.add(a["id"])
        if a.get("id") in SCENARIOS:
            self.panel, self.panel_tag = a["id"], tag
            self.panel_text[self.panel] = set()
        if tag == self.panel_tag:
            self.panel_depth += 1
        if "data-scenario" in a:
            require(a["aria-controls"] == a["data-scenario"], "Demo control points to wrong panel")
            self.toggles.add(a["data-scenario"])
        if "href" in a:
            url = urljoin(self.url, a["href"])
            self.refs.add(url)
            if tag == "a":
                self.links.add(url)
            if tag == "link" and a.get("rel") == "canonical":
                self.canonical = a["href"]
            if tag == "link" and a.get("type") == "application/rss+xml":
                self.feed_url = url
        if tag in {"img", "script"} and "src" in a:
            self.refs.add(urljoin(self.url, a["src"]))
        if tag == "meta":
            self.meta[a.get("name") or a.get("property", "")] = a.get("content", "")
        if tag == "h1":
            self.headings.append("")
            self.capture = tag
        if tag == "code" and a.get("id") == "yaml":
            self.capture = tag
        if tag == "title" or (tag == "script" and a.get("type") == "application/ld+json"):
            self.capture = tag

    def handle_endtag(self, tag: str) -> None:
        if self.capture == tag:
            self.capture = ""
        if tag == self.panel_tag:
            self.panel_depth -= 1
            if self.panel_depth == 0:
                self.panel = self.panel_tag = ""

    def handle_data(self, data: str) -> None:
        if self.panel:
            self.panel_text[self.panel].add(data.strip().lower())
        if self.capture == "title":
            self.title += data
        elif self.capture == "script":
            self.schema += data
        elif self.capture == "h1":
            self.headings[-1] += data
        elif self.capture == "code":
            self.starter += data


def check_page(site: Path, page: Page, kind: str) -> dict[str, str]:
    url, meta = page.url, page.meta
    require(len(page.headings) == 1 and page.headings[0], f"{url} needs exactly one H1")
    require(page.canonical == meta.get("og:url") == url, f"Wrong canonical URL on {url}")
    require(
        page.feed_url == FEED and (url == GUIDE or GUIDE in page.links),
        f"Missing feed or guide on {url}",
    )
    require("noindex" not in meta.get("robots", "").lower(), f"Public page excluded on {url}")
    require(page.title and meta.get("og:title") == page.title, f"Inconsistent title on {url}")
    desc = meta.get("description")
    require(desc and meta.get("og:description") == desc, f"Inconsistent description on {url}")
    require(meta.get("twitter:card") == "summary_large_image", f"Missing social card on {url}")
    article = kind == "BlogPosting"
    require(meta.get("og:type") == ("article" if article else "website"), f"Wrong og:type on {url}")
    data: dict[str, str] = json.loads(page.schema)
    require(
        data.get("@type") == kind and data.get("@context") == "https://schema.org",
        f"Invalid structured data on {url}",
    )
    require(data["url"] == url and data["description"] == desc, f"Stale JSON-LD on {url}")
    if article:
        require(
            data["headline"] == page.headings[0] and page.title.startswith(data["headline"]),
            f"Article headline differs from its title on {url}",
        )
        require(
            meta["article:published_time"].startswith(data["datePublished"] + "T")
            and data["mainEntityOfPage"] == url,
            f"Article metadata differs on {url}",
        )
    for ref in sorted(page.refs):
        if urlsplit(ref).netloc != urlsplit(BASE).netloc:
            continue
        dest, anchor = urldefrag(ref)
        file = local(site, dest)
        if anchor:
            require(f'id="{anchor}"' in file.read_text(encoding="utf-8"), f"Broken anchor: {ref}")
        if file.suffix == ".webp":
            with file.open("rb") as stream:
                header = stream.read(16)
            require(
                header[:4] == b"RIFF"
                and header[8:15] == b"WEBPVP8"
                and int.from_bytes(header[4:8], "little") + 8 == file.stat().st_size,
                f"Invalid WebP: {ref}",
            )
    image = meta["og:image"]
    require(data["image"] == image, f"Stale JSON-LD image on {url}")
    png = local(site, image).read_bytes()
    size = (int(meta["og:image:width"]), int(meta["og:image:height"]))
    require(
        png.startswith(b"\x89PNG\r\n\x1a\n\x00\x00\x00\x0dIHDR")
        and png.endswith(b"IEND\xae\x42\x60\x82")
        and struct.unpack(">II", png[16:24]) == size == (1200, 630),
        f"Expected a 1200 by 630 social PNG: {image}",
    )
    return data


def xml(path: Path) -> ElementTree.Element:
    text = path.read_text(encoding="utf-8")
    require("<!DOCTYPE" not in text, f"Unexpected DTD in {path.name}")
    return ElementTree.fromstring(text)  # noqa: S314 - generated local XML, no DTD


def check_articles(site: Path, home: Page) -> int:
    journal = Page(site, BLOG)
    check_page(site, journal, "Blog")
    sources = Path(__file__).resolve().parents[1] / "docs/blog"
    posts = {BLOG + p.stem + "/": p.stem for p in sources.glob("*.md") if p.name != "index.md"}
    require(
        posts and posts.keys() <= home.links & journal.links, "Missing article link on home or blog"
    )
    feed = xml(local(site, FEED))
    require(feed.findtext("channel/link") == BLOG, "Incorrect RSS channel URL")
    items = feed.findall("channel/item")
    require(
        sorted(item.findtext("link", "") for item in items) == sorted(posts),
        "RSS article list differs",
    )
    search = json.loads(local(site, BASE + "search/search_index.json").read_bytes())
    require(
        not any(doc["location"].startswith("plans/") for doc in search["docs"]),
        "Internal plans in the documentation search index",
    )
    sitemap = xml(local(site, BASE + "sitemap.xml"))
    urls = sitemap.findall("{*}url")
    indexed = {item.findtext("{*}loc", ""): item.findtext("{*}lastmod") for item in urls}
    require(len(indexed) == len(urls), "Duplicate sitemap URL")
    require({BASE, BLOG, GUIDE, *posts} <= indexed.keys(), "Sitemap lacks a public page")
    for url in indexed:
        require(not url.startswith(BASE + "plans/"), f"Internal plan in sitemap: {url}")
        local(site, url)
    for item in items:
        url = item.findtext("link", "")
        page = Page(site, url)
        data = check_page(site, page, "BlogPosting")
        image = BASE + "assets/images/" + posts[url] + ".webp"
        require(image in page.refs & home.refs & journal.refs, f"Missing article image: {image}")
        require(
            item.findtext("guid") == url
            and item.findtext("title") == data["headline"]
            and item.findtext("description") == data["description"],
            f"Stale RSS entry for {url}",
        )
        date = parsedate_to_datetime(item.findtext("pubDate", "")).date().isoformat()
        require(
            date == indexed[url] == data["datePublished"], f"Publication dates differ for {url}"
        )
    return len(posts)


def demo(cwd: Path, *args: str) -> dict[str, object]:
    result = subprocess.run(  # noqa: S603
        [sys.executable, "-I", "-m", "streamt", "-o", "json", "demo", *args],
        cwd=cwd,
        capture_output=True,
        check=True,
        timeout=60,
    )
    payload: dict[str, object] = json.loads(result.stdout)
    return payload


def check_demo(site: Path, home: Page, scratch: Path, runner: Path | None) -> None:
    require(
        set(SCENARIOS) <= home.toggles and {"review", *SCENARIOS} <= home.ids,
        "Landing page needs both demo controls and panels",
    )
    require({BASE + ZIP, BLOG, BASE + "documentation/"} <= home.links, "Missing landing page link")
    require(
        {BASE + "assets/site.js", BASE + "assets/stylesheets/site.css"} <= home.refs,
        "Missing landing page script or stylesheet",
    )
    for name in SCENARIOS:
        url = BASE + f"assets/reviews/{name}.json"
        require(url in home.links, f"Missing full demo report: {url}")
        saved = json.loads(local(site, url).read_bytes())
        actual = demo(scratch, "--scenario", name)
        # Fixed author, dates and inputs make even the two demo commit IDs stable.
        require(
            json.dumps(saved, sort_keys=True) == json.dumps(actual, sort_keys=True),
            f"Stale {name} report. Regenerate with streamt -o json demo --scenario {name}",
        )
        selected = saved["data"]["declarations"]["selection"]
        labels = {key.partition(":")[2] for key in selected["resources"]}
        labels.update(team.removesuffix("-team") for team in selected["owners"])
        require(labels <= home.panel_text[name], f"Missing teams or resources on the {name} panel")
    replay_url = BASE + "assets/reviews/replay.json"
    require(replay_url in home.links, "Missing event replay evidence")
    recorded = json.loads(local(site, replay_url).read_bytes())
    replay = recorded["data"]["replay"]
    if runner:
        actual = demo(scratch, "--runner-dir", str(runner.resolve()))
        require(
            recorded == actual,
            "Stale replay report. Regenerate with streamt -o json demo --runner-dir PATH",
        )
    recorded["data"]["replay"] = None
    require(
        recorded == json.loads(local(site, BASE + "assets/reviews/filter.json").read_bytes()),
        "The recorded replay must refer to the same filter change",
    )
    require(
        replay["output_schema_changed"] is False
        and replay["fixtures"]
        == {
            "total": 5,
            "emitted_before": 3,
            "emitted_after": 1,
            "added": [],
            "changed": [],
            "removed": [2, 3],
        },
        "Update the replay example and narrative together",
    )
    baseline = scratch / "streaming-org"
    demo(scratch, "--write", str(baseline))
    expected = {p.relative_to(scratch).as_posix(): p for p in baseline.rglob("*") if p.is_file()}
    require(
        expected
        and all(p.suffix == ".yml" or p.name == "payments.jsonl" for p in expected.values()),
        "Unexpected CLI demo files",
    )
    # Never extract or follow archive paths. Exact names also reject duplicates and traversal.
    with ZipFile(local(site, BASE + ZIP)) as archive:
        require(
            sorted(archive.namelist()) == sorted(expected), "Download differs from demo --write"
        )
        for entry in archive.infolist():
            mode = entry.external_attr >> 16
            require(
                entry.orig_filename == entry.filename
                and stat.S_IFMT(mode) in (0, stat.S_IFREG)
                and not mode & 0o111,
                f"Unsafe ZIP member: {entry.filename}",
            )
            content = expected[entry.filename].read_bytes()
            require(
                entry.file_size == len(content) and archive.read(entry) == content,
                f"Stale ZIP member: {entry.filename}",
            )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--site-dir", type=Path, default=Path("site"))
    parser.add_argument(
        "--runner-dir", type=Path, help="Recompute the event replay using this trusted Java build"
    )
    args = parser.parse_args()
    site = args.site_dir.resolve()
    try:
        home = Page(site, BASE)
        check_page(site, home, "SoftwareSourceCode")
        guide = Page(site, GUIDE)
        check_page(site, guide, "TechArticle")
        sample = BASE + "assets/stream_project.yml"
        require(
            sample in guide.links
            and guide.starter == local(site, sample).read_text(encoding="utf-8"),
            "The first-review YAML preview and its download differ",
        )
        count = check_articles(site, home)
        with TemporaryDirectory(prefix="streamt-site-") as tmp:
            check_demo(site, home, Path(tmp), args.runner_dir)
    except (
        OSError,
        ValueError,
        KeyError,
        BadZipFile,
        ElementTree.ParseError,
        subprocess.SubprocessError,
    ) as exc:
        parser.exit(1, f"Site check failed: {exc}\n")
    sys.stdout.write(
        f"Verified landing page, guide, {count} articles, metadata, RSS, sitemap, CLI reports and download.\n"
    )


if __name__ == "__main__":
    main()
