"""Download the files attached to an AMIS resource page.

Usage:
    python amis_extractor.py                 # the default resource page
    python amis_extractor.py <page link>     # another resource page
    python amis_extractor.py --force         # download again

Output, in data/amis/<resource id>/:
    the downloaded files
    page.txt, page.html   what the page showed
    api.json              the data the page loaded
    <name>.txt            text of each PDF
    <name>.tables.json    table cells from each PDF
    manifest.json         what was downloaded, from where, and when
"""
from __future__ import annotations

import argparse
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urljoin, urlsplit

log = logging.getLogger("amis_extractor")

DEFAULT_URL = ("https://www.amis-outlook.org/list-details/resources/"
               "fym6xgtetyjny0hvsqc2aagk")
FILE_TYPES = (".pdf", ".xlsx", ".xls", ".csv", ".zip", ".docx", ".pptx")


def is_file_link(link: str) -> bool:
    return urlsplit(link).path.lower().endswith(FILE_TYPES)


def is_address(value: str) -> bool:
    """A real link, not just a file name such as File.pdf."""
    return value.startswith(("http://", "https://", "/"))


def strings_in(node):
    """Every string anywhere inside a piece of JSON."""
    if isinstance(node, str):
        yield node
    elif isinstance(node, dict):
        for value in node.values():
            yield from strings_in(value)
    elif isinstance(node, list):
        for value in node:
            yield from strings_in(value)


def find_record(node, resource_id: str) -> dict | None:
    """Find the JSON object that describes this resource."""
    if isinstance(node, dict):
        if resource_id in (node.get("documentId"), node.get("id"),
                           node.get("slug")):
            return node
        children = node.values()
    elif isinstance(node, list):
        children = node
    else:
        return None
    for child in children:
        record = find_record(child, resource_id)
        if record is not None:
            return record
    return None


def pick_links(payloads: list, page_links: list[str], resource_id: str,
               page_url: str) -> list[str]:
    """Prefer the resource's own record; otherwise use the links on the page.

    payloads is a list of (address it came from, parsed JSON).
    """
    for source, payload in payloads:
        record = find_record(payload, resource_id)
        if record is None:
            continue
        links = [urljoin(source, s) for s in strings_in(record)
                 if is_address(s) and is_file_link(s)]
        if links:
            return list(dict.fromkeys(links))
    links = [urljoin(page_url, s) for s in page_links if is_file_link(s)]
    return list(dict.fromkeys(links))


def read_page(url: str) -> tuple[str, str, list, list[str]]:
    """Open the page in a headless browser (it is built by JavaScript)."""
    from playwright.sync_api import sync_playwright

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        try:
            page = browser.new_page()
            responses = []
            page.on("response", lambda r: responses.append(r))
            page.goto(url, wait_until="networkidle", timeout=90_000)
            page.wait_for_timeout(3_000)  # let late content appear

            html = page.content()
            text = page.inner_text("body")
            page_links = page.eval_on_selector_all(
                "a[href], iframe[src], embed[src], object[data]",
                "els => els.map(e => e.getAttribute('href') "
                "|| e.getAttribute('src') || e.getAttribute('data'))",
            )

            payloads = []
            for response in responses:
                if "json" in response.headers.get("content-type", ""):
                    try:
                        payloads.append((response.url, response.json()))
                    except Exception as exc:
                        log.debug("Skipped %s: %s", response.url, exc)
        finally:
            browser.close()
    return html, text, payloads, page_links


def file_name(link: str) -> str:
    name = unquote(Path(urlsplit(link).path).name)
    return re.sub(r"[^\w.\- ]", "_", name)


def download(link: str, target: Path) -> None:
    import requests
    from requests.adapters import HTTPAdapter
    from urllib3.util.retry import Retry

    session = requests.Session()
    retry = Retry(total=4, backoff_factor=2,
                  status_forcelist=(429, 500, 502, 503, 504))
    session.mount("https://", HTTPAdapter(max_retries=retry))

    partial = target.with_name(target.name + ".part")
    with session.get(link, stream=True, timeout=120) as response:
        response.raise_for_status()
        if "text/html" in response.headers.get("content-type", ""):
            raise ValueError(f"Got a web page instead of a file: {link}")
        with partial.open("wb") as handle:
            for chunk in response.iter_content(chunk_size=65_536):
                handle.write(chunk)
    partial.replace(target)  # never leaves a half-written file


def extract_pdf(pdf_path: Path) -> int:
    """Save the text and table cells; return the number of tables."""
    import pdfplumber

    tables, texts = [], []
    with pdfplumber.open(pdf_path) as pdf:
        for number, page in enumerate(pdf.pages, start=1):
            texts.append(page.extract_text() or "")
            for rows in page.extract_tables():
                tables.append({"page": number, "rows": rows})
    out = pdf_path.with_name(pdf_path.stem + ".tables.json")
    out.write_text(json.dumps(tables, ensure_ascii=False, indent=2),
                   encoding="utf-8")
    pdf_path.with_suffix(".txt").write_text("\n\n".join(texts),
                                            encoding="utf-8")
    return len(tables)


def run(url: str = DEFAULT_URL, output_dir: str = "data/amis",
        force: bool = False) -> dict:
    import requests

    resource_id = urlsplit(url).path.rstrip("/").split("/")[-1]
    folder = Path(output_dir) / resource_id
    folder.mkdir(parents=True, exist_ok=True)

    html, text, payloads, page_links = read_page(url)
    (folder / "page.html").write_text(html, encoding="utf-8")
    (folder / "page.txt").write_text(text, encoding="utf-8")
    (folder / "api.json").write_text(
        json.dumps([{"url": u, "data": d} for u, d in payloads],
                   ensure_ascii=False, indent=2), encoding="utf-8")

    links = pick_links(payloads, page_links, resource_id, url)
    if not links:
        raise RuntimeError(
            f"No downloadable file found. Check {folder / 'page.txt'} "
            "to see what the page showed."
        )

    files = []
    for link in links:
        target = folder / file_name(link)
        if target.exists() and not force:
            log.info("Already downloaded: %s", target.name)
        else:
            log.info("Downloading %s", link)
            try:
                download(link, target)
            except (requests.RequestException, ValueError) as exc:
                log.warning("Skipped: %s", exc)
                continue
        entry = {"url": link, "path": str(target),
                 "bytes": target.stat().st_size}
        if target.suffix.lower() == ".pdf":
            entry["tables"] = extract_pdf(target)
            entry["text_path"] = str(target.with_suffix(".txt"))
        files.append(entry)

    if not files:
        raise RuntimeError(
            f"Every link failed. Check {folder / 'api.json'} for the real one."
        )

    manifest = {
        "page": url,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "files": files,
    }
    (folder / "manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("url", nargs="?", default=DEFAULT_URL)
    parser.add_argument("--output-dir", default="data/amis")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    result = run(args.url, args.output_dir, args.force)
    print(json.dumps(result, ensure_ascii=False, indent=2))
