"""Build static review examples, an RSS feed and a portable starting project."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from email.utils import format_datetime
from pathlib import Path
from typing import TYPE_CHECKING
from xml.etree import ElementTree as ET
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

if TYPE_CHECKING:
    from jinja2 import Environment
    from mkdocs.config.defaults import MkDocsConfig
    from mkdocs.structure.files import Files
    from mkdocs.structure.pages import Page


def on_page_markdown(markdown: str, page: Page, **_kwargs: object) -> str:
    # Keep linked planning notes accessible without crowding product search results.
    if page.url.startswith("plans/"):
        page.meta["search"] = {"exclude": True}
    return markdown


def on_page_content(html: str, page: Page, **_kwargs: object) -> str:
    if page.meta.get("template") not in ("first-review.html", "article.html"):
        return html
    # Keep Pygments line fragments without adding an empty tab stop on each line.
    html = re.sub(r'<a id="(__codelineno-[0-9-]+)"[^>]*></a>', r'<span id="\1"></span>', html)
    return html.replace("<table>", '<table tabindex="0">').replace("<pre>", '<pre tabindex="0">')


def on_env(env: Environment, config: MkDocsConfig, files: Files) -> Environment:
    posts = [
        f.page
        for f in files.documentation_pages()
        if f.page and f.page.meta.get("template") == "article.html"
    ]
    posts.sort(key=lambda p: (p.meta["date"], p.url), reverse=True)
    env.globals["posts"] = posts
    _feed(config, posts)
    env.globals["starter"] = (Path(config.docs_dir) / "assets/stream_project.yml").read_text(
        encoding="utf-8"
    )
    reviews = Path(config.docs_dir) / "assets/reviews"
    env.globals["reviews"] = {
        key: json.loads((reviews / f"{key}.json").read_text(encoding="utf-8"))["data"]
        for key in ("filter", "contract")
    }
    replay = json.loads((reviews / "replay.json").read_text(encoding="utf-8"))["data"]["replay"]
    inputs = Path(config.docs_dir).parent / "examples/streaming-org/payments.jsonl"
    payments = [json.loads(row) for row in inputs.read_text(encoding="utf-8").splitlines()]
    env.globals["replay"] = replay
    env.globals["removed"] = [payments[n - 1] for n in replay["fixtures"]["removed"]]
    env.filters["longest"] = lambda paths: max(paths, key=len)
    env.filters["publication"] = lambda date: datetime.fromisoformat(str(date)).strftime(
        "%B %d, %Y"
    )
    return env


def _feed(config: MkDocsConfig, posts: list[Page]) -> None:
    if not config.site_url:
        raise ValueError("Set site_url to generate the blog feed")
    site = Path(config.site_dir)
    channel = ET.Element("channel")
    ET.SubElement(channel, "title").text = "streamt by Conduktor"
    ET.SubElement(channel, "link").text = config.site_url.rstrip("/") + "/blog/"
    ET.SubElement(channel, "description").text = "Engineering guides for Kafka and streaming teams."
    ET.SubElement(channel, "language").text = "en"
    for post in posts:
        item = ET.SubElement(channel, "item")
        ET.SubElement(item, "title").text = post.meta["title"]
        ET.SubElement(item, "description").text = post.meta["description"]
        ET.SubElement(item, "link").text = post.canonical_url
        ET.SubElement(item, "guid").text = post.canonical_url
        published = datetime.fromisoformat(str(post.meta["date"])).replace(tzinfo=timezone.utc)
        ET.SubElement(item, "pubDate").text = format_datetime(published, usegmt=True)
    root = ET.Element("rss", version="2.0")
    root.append(channel)
    site.mkdir(parents=True, exist_ok=True)
    ET.ElementTree(root).write(site / "feed.xml", encoding="utf-8", xml_declaration=True)


def on_post_build(config: MkDocsConfig) -> None:
    # Never include local state, credentials, build products or executable scripts.
    example = Path(config.docs_dir).parent / "examples/streaming-org"
    names = [example / "stream_project.yml", example / "payments.jsonl"]
    for folder in ("tests", "exposures", "models", "sources"):
        names.extend(sorted((example / folder).glob("*.yml")))
    with ZipFile(Path(config.site_dir) / "streamt-example.zip", "w") as archive:
        for file in names:
            if file.is_symlink():
                raise ValueError("Refusing a symbolic link in the example")
            info = ZipInfo("streaming-org/" + file.relative_to(example).as_posix())
            archive.writestr(info, file.read_bytes(), compress_type=ZIP_DEFLATED)
