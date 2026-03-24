#!/usr/bin/env python3
"""
check_links.py — Crawl a live Mintlify docs site and validate every link.

This script spins up a local Mintlify dev server (or connects to one you
already have running), then spider-crawls every reachable page to discover
links. Internal links are verified by actually fetching them from the server.
External links are checked via HTTP HEAD/GET with manual redirect tracking.

Results are printed as a markdown table (or CSV) with columns:
    status | origin | href | code | redirects | destination | resolution steps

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

# Schemes that are never checked — they aren't navigable HTTP resources.
SKIP_SCHEMES = {"mailto", "tel", "javascript"}


@dataclass
class LinkResult:
    """One row of the output report."""

    status: str           # "ok", "redirect", or "broken"
    origin: str           # Page path where the link was found (e.g. "/x-api/overview")
    href: str             # Raw href value as it appeared in the HTML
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
) -> tuple[list[tuple[str, str, str]], set[str], dict[str, int]]:
    """
    Crawl the site breadth-first starting from "/".

    Args:
        on_external_link: Optional callback(origin, href) called each time an
            external link is discovered, so checks can start during the crawl.

    Returns:
        all_links:    List of (origin_path, raw_href, kind) tuples where kind
                      is "internal", "external", or "internal_broken".
        visited:      Set of normalized internal paths that were crawled.
        page_status:  Dict mapping normalized path -> HTTP status code from crawl.
    """
    base_parsed = urlparse(base_url)
    base_host = base_parsed.hostname

    visited: set[str] = set()
    queue: asyncio.Queue[str] = asyncio.Queue()
    queue.put_nowait("/")

    all_links: list[tuple[str, str, str]] = []
    page_status: dict[str, int] = {}  # normalized path -> HTTP status
    semaphore = asyncio.Semaphore(concurrency)
    crawled_count = 0

    async def process_page(path: str):
        """Fetch a single page, parse its HTML, and extract all <a> links."""
        nonlocal crawled_count
        url = urljoin(base_url, path)
        norm = normalize_internal_path(url)
        try:
            async with semaphore:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                    page_status[norm] = resp.status
                    if resp.status != 200:
                        all_links.append((path, path, "internal_broken"))
                        return
                    html = await resp.text()
        except (aiohttp.ClientError, asyncio.TimeoutError):
            page_status[norm] = 0
            all_links.append((path, path, "internal_broken"))
            return

        crawled_count += 1
        if crawled_count % 50 == 0:
            print(f"  Crawled {crawled_count} pages...", file=sys.stderr)

        # Parse the rendered HTML and extract every anchor tag
        soup = BeautifulSoup(html, "html.parser")
        for tag in soup.find_all("a", href=True):
            raw_href = tag["href"]
            kind = classify_link(raw_href, base_host)
            if kind == "skip":
                continue

            all_links.append((path, raw_href, kind))

            if kind == "external" and on_external_link:
                on_external_link(path, raw_href)

            # If it's an internal link we haven't seen yet, enqueue it
            # for crawling in the next BFS wave.
            if kind == "internal":
                resolved = urljoin(url, raw_href)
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
    return all_links, visited, page_status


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

    max_retries = 3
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
    headers = ["status", "origin", "href", "code", "redirects", "destination", "resolution steps"]
    rows = [[r.status, r.origin, r.href, r.code, r.redirects, r.destination, r.resolution_steps] for r in results]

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
    writer.writerow(["status", "origin", "href", "code", "redirects", "destination", "resolution steps"])
    for r in results:
        row = [r.status, r.origin, r.href, r.code, r.redirects, r.destination, r.resolution_steps]
        row = [cell.replace("\n", "\\n").replace("\r", "") for cell in row]
        writer.writerow(row)
    return buf.getvalue()


CSV_HEADERS = ["status", "origin", "href", "code", "redirects", "destination", "resolution steps"]


class CsvStreamer:
    """Streams CSV rows to a file, flushing after each write."""

    def __init__(self, path: str):
        self._file = open(path, "w", newline="")
        self._writer = csv.writer(self._file)
        self._writer.writerow(CSV_HEADERS)
        self._file.flush()

    def write_result(self, r: LinkResult):
        row = [r.status, r.origin, r.href, r.code, r.redirects, r.destination, r.resolution_steps]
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
        "--format", choices=["table", "csv"], default="table", dest="fmt",
        help="Output format: 'table' for a fixed-width markdown table (default), "
             "or 'csv' for comma-separated values.",
    )
    parser.add_argument(
        "-o", "--output",
        help="Write CSV results to this file incrementally as links are checked. "
             "Implies --format csv. Use 'tail -f <file>' to watch progress.",
    )

    args = parser.parse_args()

    # --output implies CSV format
    if args.output:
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
        streamer = CsvStreamer(args.output) if args.output else None

        def record(r: LinkResult):
            """Append a result and stream it to the CSV file if active."""
            results.append(r)
            if streamer:
                streamer.write_result(r)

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
                        for origin in ext_href_origins[template.href]:
                            key = (origin, template.href)
                            if key in seen_external:
                                continue
                            seen_external.add(key)
                            record(LinkResult(
                                status=template.status,
                                origin=origin,
                                href=template.href,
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
            all_links, visited, page_status = await crawl_site(
                session, base_url, args.concurrency,
                on_external_link=on_external_link,
            )
            crawl_done.set()

            # --- Phase 2: Evaluate internal links ---
            if not args.external_only:
                internal_broken = {href for _, href, kind in all_links if kind == "internal_broken"}
                seen_internal = set()
                for origin, href, kind in all_links:
                    if kind not in ("internal", "internal_broken"):
                        continue
                    key = (origin, href)
                    if key in seen_internal:
                        continue
                    seen_internal.add(key)

                    resolved = urljoin(base_url, href)
                    norm = normalize_internal_path(resolved)
                    code = page_status.get(norm, 0)
                    code_str = str(code) if code else "-"
                    destination = resolved

                    if kind == "internal_broken" or norm in internal_broken:
                        record(LinkResult(
                            "broken", origin, href,
                            code=code_str,
                            redirects="0",
                            destination=destination,
                            resolution_steps="Remove link or update to valid internal path",
                        ))
                    else:
                        record(LinkResult(
                            "ok", origin, href,
                            code=code_str,
                            redirects="0",
                            destination=destination,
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
        status_order = {"broken": 0, "redirect": 1, "ok": 2}
        results.sort(key=lambda r: (status_order.get(r.status, 3), r.origin, r.href))

        if streamer:
            streamer.close()
            print(f"Results written to {args.output}", file=sys.stderr)
        elif args.fmt == "csv":
            print(format_csv(results), end="")
        else:
            print(format_table(results))

        broken = sum(1 for r in results if r.status == "broken")
        redirects = sum(1 for r in results if r.status == "redirect")
        print(f"\nTotal: {len(results)} links. {broken} broken, {redirects} redirects.", file=sys.stderr)

        if broken > 0:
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
