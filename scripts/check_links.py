#!/usr/bin/env python3
"""
check_links.py — crawl a live Mintlify docs site and validate every link.

A traversal for automatically producing a comprehensive link health audit for
a Mintlify website. The mechanism is based on following internal links, using
routes to index links, check their status, and monitor for changes.

This script spins up a local Mintlify dev server (or connects to one you
already have running), then spider-crawls every reachable page to discover
links. Internal links are verified by actually fetching them from the server.
External links are checked via HTTP HEAD/GET with manual redirect tracking.

Results are printed in tree format to stdout. If the parent process enables 
`-v` or `--verbose`, the stdout should only indicate broken links (status code 
!= 200).

```
changelog.mdx
⎿  /x-api/posts/sample-stream

enterprise/customer-directory.mdx
⎿  /resources/enterprise/forms/enterprise-api-interest

fundamentals/authentication/guides/v2-authentication-mapping.mdx
⎿  /x-api/posts/user-posts-timeline-by-user-id
⎿  /x-api/posts/user-mention-timeline-by-user-id
⎿  /x-api/lists/unpin-a-list

Found 119 broken links in 76 files - links where the href does not directly resolve to page.
Found 1,244 broken fragments detected — links where the #fragment target ID doesn't exist on the destination page.
```

Notice, all internal URLs are truncated to print the routes.

Also, if an output file is specified, the output format is inferred as CSV or MD based 
on the extension. It will produce a table with the following columns.

```
status | origin | href | fragment | code | redirects | destination | resolution steps
```

a destination prints URL fragment to inticate the fragment actually exists on the page.

```
ok,/x-api/spaces/introduction,/x-api/fundamentals/data-dictionary#user,user,200,0,/x-api/fundamentals/data-dictionary#user,-
```

when a URL fragment does not exist on the page, we would see

```
missing_fragment,/x-api/spaces/introduction,/x-api/fundamentals/data-dictionary#user,user,200,0,/x-api/fundamentals/data-dictionary,-
```


Prerequisites:
    pip install aiohttp beautifulsoup4
    npx @mintlify/cli@latest   (installed on-demand if auto-starting server)

Usage examples:
    # Auto-start server on port 3100, crawl everything
    python3 scripts/check_links.py

    # Point at an already-running server
    python3 scripts/check_links.py --url http://localhost:3000

    # Only check internal links (skip slow external HTTP checks)
    python3 scripts/check_links.py --url http://localhost:3000 --internal-only

    # Export broken-link report as CSV
    python3 scripts/check_links.py --format csv > report.csv

Exit codes:
    0 — all links healthy
    1 — at least one broken link found
"""

import argparse
import asyncio
import atexit
import csv
import io
import os
import signal
import subprocess
import sys
from collections import defaultdict
from dataclasses import dataclass
from urllib.parse import urljoin, urlparse

import aiohttp
from bs4 import BeautifulSoup

try:
    from playwright.async_api import async_playwright, Browser
    HAS_PLAYWRIGHT = True
except ImportError:
    HAS_PLAYWRIGHT = False

@dataclass
class LinkResult:
    """One row of the output report."""

    status: str           # "ok", "redirect", or "broken"
    origin: str           # Page path where the link was found (e.g. "/x-api/overview")
    href: str             # Raw href value as it appeared in the HTML
    fragment: str = "-"   # URL fragment (#section), or "-" if none
    code: str = "-"       # HTTP status code, or "-" for internal / connection errors
    redirects: str = "-"  # Number of redirects followed, or "-" for internal links
    destination: str = "-"  # Final resolved URL after redirects, or "-"
    resolution_steps: str = "-"  # Actionable fix suggestion, or "-" when healthy


# ---------------------------------------------------------------------------
# Server management
# ---------------------------------------------------------------------------
# When no --url is provided, the script launches `mintlify dev` as a child
# process and tears it down on exit. We use a process group so that all
# spawned child processes (Node, Next.js, etc.) are cleaned up together.
# ---------------------------------------------------------------------------

def start_server(port: int, docs_dir: str) -> subprocess.Popen:
    """
    Launch `npx @mintlify/cli@latest dev` in the background.

    The process is started in its own process group (via os.setsid) so we
    can send SIGTERM to the entire group on cleanup — Mintlify spawns
    several child processes internally.

    An atexit handler is registered as a safety net to kill the server if
    the script exits without reaching the explicit cleanup in main().
    """
    print(f"Starting Mintlify dev server on port {port}...", file=sys.stderr)
    proc = subprocess.Popen(
        ["npx", "@mintlify/cli@latest", "dev", "--port", str(port)],
        cwd=docs_dir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        preexec_fn=os.setsid,  # Create a new process group
    )

    def cleanup():
        """Kill the entire process group on exit."""
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except (ProcessLookupError, OSError):
            pass

    atexit.register(cleanup)
    return proc


async def wait_for_server(base_url: str, timeout: int = 120):
    """
    Block until the server responds with HTTP 200 on the root path.

    Polls every 2 seconds. Mintlify's dev server can take 30-60 seconds to
    compile and serve the first page, so the default timeout is 120 seconds.
    """
    deadline = asyncio.get_event_loop().time() + timeout
    async with aiohttp.ClientSession() as session:
        while asyncio.get_event_loop().time() < deadline:
            try:
                async with session.get(base_url, timeout=aiohttp.ClientTimeout(total=5)) as resp:
                    if resp.status == 200:
                        print(f"Server ready at {base_url}", file=sys.stderr)
                        return
            except (aiohttp.ClientError, asyncio.TimeoutError):
                pass
            await asyncio.sleep(2)
    print("Timed out waiting for server to start.", file=sys.stderr)
    sys.exit(1)


# ---------------------------------------------------------------------------
# Link classification
# ---------------------------------------------------------------------------
# URL schemes that are never checked — they aren't navigable HTTP resources.
SKIP_SCHEMES = {"mailto", "tel", "javascript"}

def classify_link(href: str, base_host: str) -> str:
    """
    Classify a link as 'internal', 'external', or 'skip'.

    - skip:     Fragment-only (#section), mailto:, tel:, javascript: — not checkable.
    - internal: Same host as the dev server, or relative paths.
    - external: Absolute URLs pointing to a different host.
    """
    if not href or href.startswith("#"):
        return "skip"
    parsed = urlparse(href)
    if parsed.scheme in SKIP_SCHEMES:
        return "skip"
    if parsed.scheme in ("http", "https"):
        if parsed.hostname == base_host:
            return "internal"
        return "external"
    # No scheme — treat as a relative internal link
    return "internal"


def normalize_internal_path(href: str) -> str:
    """
    Normalize an internal URL to a canonical path for deduplication.

    Strips query strings and fragments, and removes trailing slashes so
    that "/x-api/overview", "/x-api/overview/", and "/x-api/overview#auth"
    all resolve to the same key: "/x-api/overview".
    """
    parsed = urlparse(href)
    return parsed.path.rstrip("/") or "/"


# ---------------------------------------------------------------------------
# Site crawler
# ---------------------------------------------------------------------------
# The crawler does a breadth-first traversal of all pages reachable from "/".
# Each page is fetched from the live server, parsed for <a href="..."> tags,
# and new internal paths are added to the queue. External links are collected
# but not followed during the crawl phase — they're checked separately later.
# ---------------------------------------------------------------------------

async def crawl_site(
    session: aiohttp.ClientSession,
    base_url: str,
    concurrency: int,
    on_external_link=None,
) -> tuple[list[tuple[str, str, str, str]], set[str], dict[str, tuple[int, str, str]], dict[str, set[str]]]:
    """
    Crawl the site breadth-first starting from "/".

    Args:
        on_external_link: Optional callback(origin, href) called each time an
            external link is discovered, so checks can start during the crawl.

    Returns:
        all_links:    List of (origin_path, raw_href, kind, fragment) tuples.
        visited:      Set of normalized internal paths that were crawled.
        page_info:    Dict mapping normalized path ->
                      (final_code, redirect_chain, final_url).
        page_ids:     Dict mapping normalized path -> set of element id values.
    """
    base_parsed = urlparse(base_url)
    base_host = base_parsed.hostname

    visited: set[str] = set()
    queue: asyncio.Queue[str] = asyncio.Queue()
    queue.put_nowait("/")

    all_links: list[tuple[str, str, str, str]] = []
    page_info: dict[str, tuple[int, str, str]] = {}
    page_ids: dict[str, set[str]] = {}  # normalized path -> set of element id values
    semaphore = asyncio.Semaphore(concurrency)
    crawled_count = 0

    async def process_page(path: str):
        """Fetch a single page, parse its HTML, and extract all <a> links."""
        nonlocal crawled_count
        url = urljoin(base_url, path)
        norm = normalize_internal_path(url)
        try:
            async with semaphore:
                # Follow redirects manually to capture the full chain
                chain: list[str] = []
                current_url = url
                max_redirects = 10
                html = None

                for _ in range(max_redirects + 1):
                    async with session.get(
                        current_url,
                        allow_redirects=False,
                        timeout=aiohttp.ClientTimeout(total=15),
                    ) as resp:
                        code = resp.status
                        chain.append(f"{urlparse(current_url).path or '/'} ({code})")

                        if 300 <= code < 400:
                            location = resp.headers.get("Location")
                            if not location:
                                break
                            current_url = urljoin(current_url, location)
                            continue

                        if code == 200:
                            html = await resp.text()
                        break

                final_code = code
                final_url = current_url
                redirect_chain = " -> ".join(chain) if len(chain) > 1 else ""
                page_info[norm] = (final_code, redirect_chain, final_url)

                if final_code != 200:
                    all_links.append((path, path, "internal_broken", ""))
                    return
        except (aiohttp.ClientError, asyncio.TimeoutError):
            page_info[norm] = (0, "", url)
            all_links.append((path, path, "internal_broken"))
            return

        crawled_count += 1

        # Use the final URL after redirects as the origin for links
        # found on this page (e.g. / redirects to /overview, so links
        # on that page originate from /overview, not /).
        effective_origin = normalize_internal_path(final_url)

        # Parse the rendered HTML and extract every anchor tag
        soup = BeautifulSoup(html, "html.parser")

        # Collect all element IDs on this page for fragment validation
        page_ids[effective_origin] = {tag["id"] for tag in soup.find_all(id=True)}

        for tag in soup.find_all("a", href=True):
            raw_href = tag["href"]
            kind = classify_link(raw_href, base_host)
            if kind == "skip":
                continue

            frag = urlparse(raw_href).fragment or ""
            all_links.append((effective_origin, raw_href, kind, frag))

            if kind == "external" and on_external_link:
                on_external_link(effective_origin, raw_href)

            # If it's an internal link we haven't seen yet, enqueue it
            # for crawling in the next BFS wave.
            if kind == "internal":
                resolved = urljoin(final_url, raw_href)
                norm = normalize_internal_path(resolved)
                if norm not in visited:
                    visited.add(norm)
                    queue.put_nowait(norm)

    # BFS: process pages in waves. Each wave fetches all currently-queued
    # pages concurrently, which may discover new pages for the next wave.
    visited.add("/")
    while not queue.empty():
        batch = []
        while not queue.empty():
            batch.append(queue.get_nowait())
        await asyncio.gather(*(process_page(p) for p in batch))

    print(f"  Crawled {crawled_count} pages total.", file=sys.stderr)
    return all_links, visited, page_info, page_ids


# ---------------------------------------------------------------------------
# External link checking
# ---------------------------------------------------------------------------
# External links are checked independently from the crawl. Each unique URL
# is checked once (deduplicated), with per-domain locking to avoid
# overwhelming any single host.
#
# Strategy per URL:
#   1. Send HTTP HEAD (fast, avoids downloading body).
#   2. If HEAD returns 405 or 403, retry with GET (some servers reject HEAD).
#   3. Follow redirects manually (up to 10 hops) to capture the full chain.
#   4. Record the final status code and destination URL.
# ---------------------------------------------------------------------------

MAX_RETRIES = 6 # 1s, 2s, 4s, 8s, 16s, 32s

async def check_external_link(
    session: aiohttp.ClientSession,
    origin: str,
    href: str,
    timeout: int,
    semaphore: asyncio.Semaphore,
    domain_locks: dict[str, asyncio.Lock],
    browser: "Browser | None" = None,
) -> LinkResult:
    """
    Check a single external URL with concurrency and per-domain rate limiting.

    The semaphore limits total concurrent requests across all domains.
    The domain_locks dict ensures only one request per domain at a time,
    preventing rate-limit bans from aggressive parallel checking.

    If a browser instance is provided and the URL returns 403 after all
    retries, falls back to a headless Chromium check to bypass JS challenges.
    """
    domain = urlparse(href).netloc
    if domain not in domain_locks:
        domain_locks[domain] = asyncio.Lock()

    max_retries = MAX_RETRIES
    for attempt in range(max_retries):
        async with semaphore:
            async with domain_locks[domain]:
                result = await _do_external_check(session, origin, href, timeout)
        # Retry on transient failures (timeouts, connection errors, 429, 5xx)
        if result.status == "broken" and attempt < max_retries - 1:
            code_str = result.code
            is_transient = (
                code_str == "-"  # timeout / connection error
                or code_str == "429"
                or (code_str.isdigit() and int(code_str) >= 500)
            )
            if is_transient:
                delay = 2 ** attempt  # 1s, 2s, 4s
                await asyncio.sleep(delay)
                continue
        break

    # Fall back to headless browser for 403s (likely Cloudflare JS challenge)
    if result.code == "403" and browser is not None:
        result = await _do_browser_check(browser, origin, href, timeout)

    return result


async def _do_external_check(
    session: aiohttp.ClientSession,
    origin: str,
    href: str,
    timeout: int,
) -> LinkResult:
    """
    Perform the actual HTTP check for an external URL.

    Follows redirects manually (up to 10 hops) so we can count them and
    report the full redirect chain. Falls back from HEAD to GET when
    servers reject HEAD requests.
    """
    url = href
    redirect_count = 0
    max_redirects = 10
    final_code = None

    try:
        while redirect_count <= max_redirects:
            # Try HEAD first — it's faster since we don't need the body
            try:
                resp = await session.head(
                    url,
                    allow_redirects=False,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                )
                code = resp.status
            except aiohttp.ClientResponseError:
                resp = await session.get(
                    url,
                    allow_redirects=False,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                )
                code = resp.status

            # Some servers return 405 Method Not Allowed or 403 Forbidden
            # for HEAD requests — fall back to GET
            if code in (405, 403):
                resp = await session.get(
                    url,
                    allow_redirects=False,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                )
                code = resp.status

            final_code = code

            # Handle redirects manually to track the chain
            if 300 <= code < 400:
                location = resp.headers.get("Location")
                if not location:
                    break  # Redirect with no Location header — treat as final
                # Convert relative Location headers to absolute URLs
                if not location.startswith("http"):
                    parsed = urlparse(url)
                    location = f"{parsed.scheme}://{parsed.netloc}{location}"
                url = location
                redirect_count += 1
                continue
            break

        # Determine result based on final status code
        if final_code and 200 <= final_code < 300:
            if redirect_count > 0:
                return LinkResult(
                    "redirect", origin, href,
                    code=str(final_code),
                    redirects=str(redirect_count),
                    destination=url,
                    resolution_steps=f"Update href to {url}",
                )
            return LinkResult(
                "ok", origin, href,
                code=str(final_code),
                redirects="0",
                destination=url,
            )

        return LinkResult(
            "broken", origin, href,
            code=str(final_code) if final_code else "-",
            redirects=str(redirect_count),
            destination=url,
            resolution_steps=f"HTTP {final_code}; remove link or find replacement URL",
        )

    except asyncio.TimeoutError:
        return LinkResult(
            "broken", origin, href,
            resolution_steps="Request timed out; verify URL manually",
        )
    except aiohttp.ClientConnectorError:
        return LinkResult(
            "broken", origin, href,
            resolution_steps="Connection refused; verify URL manually",
        )
    except aiohttp.ClientError as e:
        if "DNS" in str(e) or "resolve" in str(e).lower():
            return LinkResult(
                "broken", origin, href,
                resolution_steps="Domain does not resolve; remove or replace link",
            )
        return LinkResult(
            "broken", origin, href,
            resolution_steps=f"{type(e).__name__}; verify URL manually",
        )
    except Exception as e:
        msg = str(e).replace("\n", "\\n").replace("\r", "")
        return LinkResult(
            "broken", origin, href,
            resolution_steps=f"{type(e).__name__}: {msg}",
        )


async def _do_browser_check(
    browser: "Browser",
    origin: str,
    href: str,
    timeout: int,
) -> LinkResult:
    """
    Fall back to a headless browser for URLs that return 403 via aiohttp.

    Some sites (e.g. x.com) use Cloudflare JS challenges that block
    non-browser clients. A real Chromium instance can pass these challenges.
    """
    page = await browser.new_page()
    try:
        await page.set_extra_http_headers({
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.5",
        })
        resp = await page.goto(href, wait_until="networkidle", timeout=timeout * 1000)
        code = resp.status if resp else 0
        final_url = page.url

        if 200 <= code < 300:
            return LinkResult(
                "ok", origin, href,
                code=str(code),
                redirects="0",
                destination=final_url,
            )
        return LinkResult(
            "broken", origin, href,
            code=str(code),
            destination=final_url,
            resolution_steps=f"HTTP {code} (browser check); remove link or find replacement URL",
        )
    except Exception as e:
        msg = str(e).replace("\n", "\\n").replace("\r", "")
        return LinkResult(
            "broken", origin, href,
            resolution_steps=f"Browser check failed: {type(e).__name__}: {msg}",
        )
    finally:
        await page.close()


# ---------------------------------------------------------------------------
# Output formatting
# ---------------------------------------------------------------------------

def format_table(results: list[LinkResult]) -> str:
    """
    Format results as a fixed-width markdown table.

    Column widths auto-expand to fit the longest value in each column,
    so the table remains readable even with long URLs.
    """
    headers = ["status", "origin", "href", "fragment", "code", "redirects", "destination", "resolution steps"]
    rows = [[r.status, r.origin, r.href, r.fragment, r.code, r.redirects, r.destination, r.resolution_steps] for r in results]

    # Calculate column widths based on headers and data
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))

    def fmt_row(cells):
        return "| " + " | ".join(c.ljust(widths[i]) for i, c in enumerate(cells)) + " |"

    lines = [
        fmt_row(headers),
        "| " + " | ".join("-" * w for w in widths) + " |",
    ]
    for row in rows:
        lines.append(fmt_row(row))
    return "\n".join(lines)


def format_csv(results: list[LinkResult]) -> str:
    """Format results as CSV for import into spreadsheets or other tools."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(CSV_HEADERS)
    for r in results:
        row = [r.status, r.origin, r.href, r.fragment, r.code, r.redirects, r.destination, r.resolution_steps]
        row = [cell.replace("\n", "\\n").replace("\r", "") for cell in row]
        writer.writerow(row)
    return buf.getvalue()


CSV_HEADERS = ["status", "origin", "href", "fragment", "code", "redirects", "destination", "resolution steps"]


def format_tree(results: list[LinkResult]) -> str:
    """
    Format results as a tree grouped by origin file.

    Only shows broken and missing_fragment results. Each origin is printed
    once, with broken hrefs indented beneath it.
    """
    broken = [r for r in results if r.status in ("broken", "missing_fragment")]
    if not broken:
        return "No broken links found."

    # Group by origin
    groups: dict[str, list[LinkResult]] = {}
    for r in broken:
        # Convert route to .mdx filename (strip leading slash)
        origin_file = r.origin.lstrip("/")
        if origin_file:
            origin_file += ".mdx"
        else:
            origin_file = "index.mdx"
        groups.setdefault(origin_file, []).append(r)

    lines: list[str] = []
    for origin_file in sorted(groups):
        lines.append(origin_file)
        for r in groups[origin_file]:
            # Truncate internal hrefs to route only
            parsed = urlparse(r.href)
            display_href = parsed.path or r.href
            if parsed.fragment:
                display_href += "#" + parsed.fragment
            lines.append(f" \u23bf  {display_href}")
        lines.append("")

    # Summary
    broken_links = sum(1 for r in broken if r.status == "broken")
    missing_frags = sum(1 for r in broken if r.status == "missing_fragment")
    broken_files = len({r.origin for r in broken if r.status == "broken"})
    frag_files = len({r.origin for r in broken if r.status == "missing_fragment"})

    if broken_links:
        lines.append(f"Found {broken_links:,} broken links in {broken_files} files - links where the href does not directly resolve to page.")
    if missing_frags:
        lines.append(f"Found {missing_frags:,} broken fragments detected \u2014 links where the #fragment target ID doesn't exist on the destination page.")

    return "\n".join(lines)


def _origin_to_file(origin: str) -> str:
    """Convert a route like '/x-api/overview' to 'x-api/overview.mdx'."""
    f = origin.lstrip("/")
    return f"{f}.mdx" if f else "index.mdx"


def _display_href(r: LinkResult) -> str:
    """Truncate an href to its route for tree display."""
    parsed = urlparse(r.href)
    h = parsed.path or r.href
    if parsed.fragment:
        h += "#" + parsed.fragment
    return h


class TreeStream:
    """Prints broken/missing_fragment results as a tree, one line at a time."""

    def __init__(self, file=None):
        self._file = file or sys.stdout
        self._current_origin: str | None = None
        self._broken_count = 0
        self._frag_count = 0
        self._broken_origins: set[str] = set()
        self._frag_origins: set[str] = set()

    def write_result(self, r: LinkResult):
        if r.status not in ("broken", "missing_fragment"):
            return
        origin_file = _origin_to_file(r.origin)
        if origin_file != self._current_origin:
            if self._current_origin is not None:
                print("", file=self._file, flush=True)
            self._current_origin = origin_file
            print(origin_file, file=self._file, flush=True)
        print(f" \u23bf  {_display_href(r)}", file=self._file, flush=True)
        if r.status == "broken":
            self._broken_count += 1
            self._broken_origins.add(r.origin)
        else:
            self._frag_count += 1
            self._frag_origins.add(r.origin)

    def print_summary(self):
        if self._current_origin is not None:
            print("", file=self._file)
        if self._broken_count:
            print(
                f"Found {self._broken_count:,} broken links in "
                f"{len(self._broken_origins)} files - links where the href "
                f"does not directly resolve to page.",
                file=self._file,
            )
        if self._frag_count:
            print(
                f"Found {self._frag_count:,} broken fragments detected "
                f"\u2014 links where the #fragment target ID doesn't exist "
                f"on the destination page.",
                file=self._file,
            )


class CsvStream:
    """Streams CSV rows to a file, flushing after each write."""

    def __init__(self, path: str):
        self._file = open(path, "w", newline="")
        self._writer = csv.writer(self._file)
        self._writer.writerow(CSV_HEADERS)
        self._file.flush()

    def write_result(self, r: LinkResult):
        row = [r.status, r.origin, r.href, r.fragment, r.code, r.redirects, r.destination, r.resolution_steps]
        row = [cell.replace("\n", "\\n").replace("\r", "") for cell in row]
        self._writer.writerow(row)
        self._file.flush()

    def close(self):
        self._file.close()


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

async def main():
    parser = argparse.ArgumentParser(
        description="Crawl a Mintlify docs site and check all links.",
        epilog="""
examples:
  %(prog)s                                  Auto-start server, check everything
  %(prog)s --url http://localhost:3000       Use existing server
  %(prog)s --internal-only                  Skip external URL checks
  %(prog)s --format csv > report.csv        Export as CSV
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    # Server options
    server_group = parser.add_argument_group("server", "Control how the Mintlify dev server is started")
    server_group.add_argument(
        "--url",
        help="Base URL of an already-running server. When provided, the script "
             "skips auto-starting a server and crawls this URL directly.",
    )
    server_group.add_argument(
        "--port", type=int, default=3100,
        help="Port for the auto-started Mintlify dev server (default: 3100). "
             "Ignored when --url is provided.",
    )
    server_group.add_argument(
        "--dir", default=".",
        help="Docs directory containing docs.json, used as the working directory "
             "for the auto-started server (default: current directory).",
    )

    # Scope options
    scope_group = parser.add_argument_group("scope", "Control which links are checked")
    scope_group.add_argument(
        "--external-only", action="store_true",
        help="Only report external link results (skip internal link reporting).",
    )
    scope_group.add_argument(
        "--internal-only", action="store_true",
        help="Only report internal link results (skip external HTTP checks). "
             "Much faster since it only crawls the local server.",
    )

    # Performance options
    perf_group = parser.add_argument_group("performance", "Tune concurrency and timeouts")
    perf_group.add_argument(
        "--concurrency", type=int, default=10,
        help="Max concurrent HTTP requests for both crawling and external "
             "link checking (default: 10).",
    )
    perf_group.add_argument(
        "--timeout", type=int, default=10,
        help="Per-request timeout in seconds for external link checks (default: 10).",
    )
    perf_group.add_argument(
        "--no-browser", action="store_true",
        help="Disable headless browser fallback for 403 responses. "
             "By default, URLs returning 403 are re-checked with Chromium "
             "to bypass Cloudflare-style JS challenges (requires playwright).",
    )

    # Output options
    parser.add_argument(
        "--format", choices=["tree", "table", "csv"], default="tree", dest="fmt",
        help="Output format: 'tree' for grouped broken-link tree (default), "
             "'table' for a fixed-width markdown table, "
             "or 'csv' for comma-separated values.",
    )
    parser.add_argument(
        "-o", "--output",
        help="Write CSV results to this file incrementally as links are checked. "
             "Implies --format csv. Use 'tail -f <file>' to watch progress.",
    )

    args = parser.parse_args()

    # --output implies format from extension
    if args.output:
        if args.output.endswith(".md"):
            args.fmt = "table"
        else:
            args.fmt = "csv"

    # --- Start or connect to the server ---
    server_proc = None
    if args.url:
        base_url = args.url.rstrip("/")
    else:
        base_url = f"http://localhost:{args.port}"
        server_proc = start_server(args.port, os.path.abspath(args.dir))
        await wait_for_server(base_url)

    try:
        results: list[LinkResult] = []
        streamer = CsvStream(args.output) if args.output and args.fmt == "csv" else None
        tree_streamer = TreeStream() if args.fmt == "tree" and not args.output else None

        def record(r: LinkResult):
            """Append a result and stream it to the output if active."""
            results.append(r)
            if streamer:
                streamer.write_result(r)
            if tree_streamer:
                tree_streamer.write_result(r)

        # --- Launch headless browser for 403 fallback ---
        use_browser = HAS_PLAYWRIGHT and not args.no_browser and not args.internal_only
        pw_context = None
        browser = None
        if use_browser:
            pw_context = await async_playwright().start()
            browser = await pw_context.chromium.launch(headless=True)
            print("Headless browser ready for Cloudflare fallback.", file=sys.stderr)
        elif not args.no_browser and not args.internal_only and not HAS_PLAYWRIGHT:
            print(
                "Warning: playwright not installed — 403 fallback disabled. "
                "Install with: pip install playwright && playwright install chromium",
                file=sys.stderr,
            )

        # --- Shared state for external checks fired during crawl ---
        ext_semaphore = asyncio.Semaphore(args.concurrency)
        ext_domain_locks: dict[str, asyncio.Lock] = {}
        ext_futures: dict[str, asyncio.Task] = {}   # href -> Task[LinkResult]
        ext_href_origins: dict[str, list[str]] = defaultdict(list)

        async with aiohttp.ClientSession(
            headers={"User-Agent": "docs-link-checker/1.0"},
            max_field_size=16384,  # Some sites (e.g. x.com) send very large headers
        ) as session:

            # Callback: fired each time crawl_site discovers an external link.
            # Kicks off the HTTP check immediately so it runs concurrently with
            # the ongoing crawl — results stream to the CSV as they finish.
            def on_external_link(origin: str, href: str):
                ext_href_origins[href].append(origin)
                if href not in ext_futures and not args.internal_only:
                    ext_futures[href] = asyncio.ensure_future(
                        check_external_link(
                            session, origin, href,
                            args.timeout, ext_semaphore, ext_domain_locks,
                            browser=browser,
                        )
                    )

            # Background task: drains completed external futures and streams
            # results to the CSV file while the crawl is still running.
            seen_external: set[tuple[str, str]] = set()
            crawl_done = asyncio.Event()

            async def drain_external_results():
                drained: set[str] = set()
                while True:
                    # Snapshot current futures and find newly completed ones
                    for href, task in list(ext_futures.items()):
                        if href in drained or not task.done():
                            continue
                        drained.add(href)
                        template = task.result()
                        frag = urlparse(template.href).fragment or "-"
                        for origin in ext_href_origins[template.href]:
                            key = (origin, template.href)
                            if key in seen_external:
                                continue
                            seen_external.add(key)
                            record(LinkResult(
                                status=template.status,
                                origin=origin,
                                href=template.href,
                                fragment=frag,
                                code=template.code,
                                redirects=template.redirects,
                                destination=template.destination,
                                resolution_steps=template.resolution_steps,
                            ))
                    if crawl_done.is_set() and len(drained) == len(ext_futures):
                        break
                    await asyncio.sleep(0.5)

            drainer = asyncio.ensure_future(drain_external_results())

            # --- Phase 1: Crawl the site ---
            print("Crawling site for links...", file=sys.stderr)
            all_links, visited, page_info, page_ids = await crawl_site(
                session, base_url, args.concurrency,
                on_external_link=on_external_link,
            )
            crawl_done.set()

            # --- Phase 2: Evaluate internal links ---
            if not args.external_only:
                internal_broken = {href for _, href, kind, _ in all_links if kind == "internal_broken"}
                seen_internal = set()
                for origin, href, kind, frag in all_links:
                    if kind not in ("internal", "internal_broken"):
                        continue
                    key = (origin, href)
                    if key in seen_internal:
                        continue
                    seen_internal.add(key)

                    frag_display = frag if frag else "-"
                    resolved = urljoin(base_url, href)
                    norm = normalize_internal_path(resolved)
                    info = page_info.get(norm)
                    redirect_chain = ""
                    if info:
                        code, redirect_chain, final_url = info
                        code_str = str(code) if code else "-"
                        redirects = redirect_chain if redirect_chain else "0"
                        destination = final_url
                        dest_norm = normalize_internal_path(final_url)
                    else:
                        code_str = "-"
                        redirects = "0"
                        destination = resolved
                        dest_norm = norm

                    is_broken = kind == "internal_broken" or norm in internal_broken

                    # Validate fragment: check if the target element ID exists
                    if not is_broken and frag:
                        dest_ids = page_ids.get(dest_norm, set())
                        if frag not in dest_ids:
                            record(LinkResult(
                                "missing_fragment", origin, href,
                                fragment=frag_display,
                                code=code_str,
                                redirects=redirects,
                                destination=normalize_internal_path(destination),
                                resolution_steps=f"Fragment '#{frag}' not found on destination page",
                            ))
                            continue

                    # Build destination with fragment for display
                    dest_display = normalize_internal_path(destination)
                    if frag:
                        dest_display = dest_display + "#" + frag

                    if is_broken:
                        record(LinkResult(
                            "broken", origin, href,
                            fragment=frag_display,
                            code=code_str,
                            redirects=redirects,
                            destination=normalize_internal_path(destination),
                            resolution_steps="Remove link or update to valid internal path",
                        ))
                    elif redirect_chain:
                        record(LinkResult(
                            "redirect", origin, href,
                            fragment=frag_display,
                            code=code_str,
                            redirects=redirects,
                            destination=dest_display,
                            resolution_steps=f"Update href to {dest_display}",
                        ))
                    else:
                        record(LinkResult(
                            "ok", origin, href,
                            fragment=frag_display,
                            code=code_str,
                            redirects=redirects,
                            destination=dest_display,
                        ))

            # --- Phase 3: Wait for remaining external checks ---
            if not args.internal_only and ext_futures:
                remaining = sum(1 for f in ext_futures.values() if not f.done())
                if remaining:
                    print(
                        f"Waiting for {remaining} of {len(ext_futures)} "
                        f"external URL checks to finish...",
                        file=sys.stderr,
                    )
                await drainer
            else:
                drainer.cancel()

        # --- Phase 4: Sort and output ---
        status_order = {"broken": 0, "missing_fragment": 1, "redirect": 2, "ok": 3}
        results.sort(key=lambda r: (status_order.get(r.status, 4), r.origin, r.href))

        if streamer:
            streamer.close()
            print(f"Results written to {args.output}", file=sys.stderr)
        elif args.output and args.fmt == "table":
            # Write markdown table to .md file
            with open(args.output, "w") as f:
                f.write(format_table(results))
                f.write("\n")
            print(f"Results written to {args.output}", file=sys.stderr)
        elif args.fmt == "csv":
            print(format_csv(results), end="")
        elif args.fmt == "table":
            print(format_table(results))
        elif tree_streamer:
            # Tree was already printed incrementally — just print summary
            tree_streamer.print_summary()

        broken_count = sum(1 for r in results if r.status == "broken")
        frag_count = sum(1 for r in results if r.status == "missing_fragment")
        redirects = sum(1 for r in results if r.status == "redirect")
        print(f"\nTotal: {len(results)} links. {broken_count} broken, {frag_count} missing fragments, {redirects} redirects.", file=sys.stderr)

        if broken_count > 0:
            sys.exit(1)

    finally:
        # Clean up browser if we started one
        if browser:
            await browser.close()
        if pw_context:
            await pw_context.stop()
        # Clean up the server process if we started one
        if server_proc:
            try:
                os.killpg(os.getpgid(server_proc.pid), signal.SIGTERM)
            except (ProcessLookupError, OSError):
                pass


if __name__ == "__main__":
    asyncio.run(main())
