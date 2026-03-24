#!/usr/bin/env python3
"""
check_links.py — validate links across a docs site.

BFS-crawls all internal pages starting from the given URL. Every outbound
href is evaluated: internal links are validated against the page graph
(status, redirects, fragment IDs); external links are checked via HTTP with
retries and optional headless-browser fallback for Cloudflare 403s.

Results are written as CSV to stdout by default. Use ``--format table`` for
a markdown table. The ``-o`` flag independently writes results to files,
with the format inferred from the extension (``.csv`` or ``.md``).

Columns: status | origin | href | fragment | code | redirects | destination | resolution steps

Prerequisites:
    pip install aiohttp beautifulsoup4

Usage examples:
    npx mintlify dev
    python3 scripts/check_links.py http://localhost:3000
    python3 scripts/check_links.py http://localhost:3000 --internal-only
    python3 scripts/check_links.py http://localhost:3000 --format table
    python3 scripts/check_links.py http://localhost:3000 -o report.csv -o report.md

Exit codes:
    0 — all links healthy
    1 — at least one broken link found
"""

import argparse
import asyncio
import csv
import logging
import os
import sys
from dataclasses import dataclass, field
from typing import Optional
from urllib.parse import urljoin, urlparse

import aiohttp
from bs4 import BeautifulSoup

try:
    from playwright.async_api import async_playwright, Browser
    HAS_PLAYWRIGHT = True
except ImportError:
    HAS_PLAYWRIGHT = False


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------


@dataclass
class LinkResult:
    """Outcome of validating a single link target."""
    status: str
    destination: str
    fragment: str = ""
    redirect_chain: list[list] = field(default_factory=list)
    resolution_steps: str = ""


@dataclass
class LinkEdge:
    """A directed link found on a crawled page."""
    origin: str
    href: str
    result: LinkResult

    @property
    def fragment(self) -> str:
        return urlparse(self.href).fragment or ""


@dataclass
class PageNode:
    """A node in the link graph: one crawled page."""
    final_route: str
    status_code: Optional[int] = None
    element_ids: set[str] = field(default_factory=set)
    redirect_chain: list[list] = field(default_factory=list)
    outbound_hrefs: list[str] = field(default_factory=list)


@dataclass
class CrawlContext:
    """Immutable environment shared across the entire crawl."""
    session: aiohttp.ClientSession
    base_url: str
    base_host: str
    timeout: int = 10
    internal_only: bool = False
    ext_semaphore: asyncio.Semaphore = field(default_factory=lambda: asyncio.Semaphore(1))
    ext_domain_locks: dict[str, asyncio.Lock] = field(default_factory=dict)
    browser: "Browser | None" = None
    verbose: bool = False
    ext_check_cache: dict[str, asyncio.Task] = field(default_factory=dict)
    int_semaphore: asyncio.Semaphore = field(default_factory=lambda: asyncio.Semaphore(5))


def classify_link(href: str, base_host: str) -> str:
    """Classify a link as internal, external, or skipped."""
    if not href:
        return "skip"

    parsed = urlparse(href)
    if parsed.scheme in ("mailto", "tel", "javascript"):
        return "skip"
    if parsed.scheme in ("http", "https"):
        return "internal" if parsed.hostname == base_host else "external"
    if parsed.scheme:
        return "skip"
    return "internal"


def normalize_internal_path(href: str) -> str:
    """Normalize an internal URL to a canonical path for deduplication."""
    parsed = urlparse(href)
    return parsed.path.rstrip("/") or "/"


class SiteDirectedGraph:
    """Graph of pages and links built incrementally during the crawl."""

    def __init__(self):
        self.pages: dict[str, PageNode] = {}
        self.route_aliases: dict[str, str] = {}

    def has_page(self, route: str) -> bool:
        norm = normalize_internal_path(route)
        canonical = self.route_aliases.get(norm, norm)
        return canonical in self.pages

    def get_page(self, route: str) -> Optional[PageNode]:
        norm = normalize_internal_path(route)
        canonical = self.route_aliases.get(norm, norm)
        return self.pages.get(canonical)

    def add_page(self, requested_route: str, node: PageNode) -> PageNode:
        requested_norm = normalize_internal_path(requested_route)
        canonical = node.final_route
        self.pages[canonical] = node
        self.route_aliases[requested_norm] = canonical
        self.route_aliases[canonical] = canonical
        return node

    async def traverse_bfs(
        self,
        root_path: str,
        ctx: CrawlContext,
        writer: "ResultWriter",
    ) -> int:
        """
        BFS over internal pages, evaluating links as they are discovered.

        Internal pages are fetched in BFS order. As each page's outbound hrefs
        are discovered, evaluation tasks are fired immediately — external checks
        run concurrently with ongoing page crawling. External URLs are
        deduplicated via ``ctx.ext_check_cache`` so each is fetched only once.

        Returns the number of pages crawled.
        """
        queue: list[str] = [root_path]
        crawled_count = 0
        eval_tasks: list[asyncio.Task] = []

        while queue:
            batch, queue = queue, []
            nodes = await asyncio.gather(*(
                fetch_page(ctx, path, self, discover_links=True)
                for path in batch
            ))

            for node in nodes:
                if node is None:
                    continue
                crawled_count += 1
                if crawled_count % 5 == 0:
                    print(f"  Visited {crawled_count} pages...", file=sys.stderr, flush=True)
                for href in node.outbound_hrefs:
                    kind = classify_link(href, ctx.base_host)
                    if kind == "internal":
                        dest = normalize_internal_path(urljoin(ctx.base_url, href))
                        if not self.has_page(dest):
                            queue.append(dest)
                    if ctx.internal_only and kind != "internal":
                        continue
                    eval_tasks.append(asyncio.ensure_future(
                        evaluate_link(ctx, self, node.final_route, href)
                    ))

        edges = await asyncio.gather(*eval_tasks)
        for edge in edges:
            if edge is not None:
                if edge.result.status in ("broken", "missing_fragment"):
                    print(f"  [{edge.result.status}] {edge.origin} \u2192 {edge.href}", file=sys.stderr, flush=True)
                writer.write_result(edge)

        return crawled_count


# ---------------------------------------------------------------------------
# Page fetching
# ---------------------------------------------------------------------------

async def fetch_page(
    ctx: CrawlContext,
    href: str,
    graph: SiteDirectedGraph,
    *,
    discover_links: bool = False,
) -> Optional[PageNode]:
    """
    Fetch a page, parse its HTML, and add a PageNode to the graph.

    Follows redirects manually (up to 10 hops) to capture the redirect chain.
    Collects element IDs for fragment validation.

    When *discover_links* is True, extracts raw hrefs from ``<a>`` tags
    into ``outbound_hrefs``.

    Returns the PageNode, or None if the page is unreachable.
    """
    if graph.has_page(href):
        return graph.get_page(href)
    if ctx.verbose:
        print(f"  FETCH {urljoin(ctx.base_url, href)}", file=sys.stderr, flush=True)
    current_url = urljoin(ctx.base_url, href)
    html = None
    code = None
    chain: list[list] = []  # [[route, status_code], ...]

    try:
        for _ in range(11):  # max 10 redirects
            async with ctx.int_semaphore, ctx.session.get(
                current_url,
                allow_redirects=False,
                timeout=aiohttp.ClientTimeout(total=ctx.timeout),
            ) as resp:
                code = resp.status
                is_internal = ctx.base_url.rstrip('/').endswith(resp.url.authority)
                route = str(resp.url.raw_path) if is_internal else str(resp.url)
                chain.append([route, code])

                if 300 <= code < 400:
                    location = resp.headers.get("Location")
                    if not location:
                        break
                    current_url = urljoin(current_url, location)
                    continue

                if code == 200:
                    html = await resp.text()

                break

    except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
        print(f"  ERROR fetching {current_url}: {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
        if ctx.verbose:
            import traceback
            traceback.print_exc(file=sys.stderr)

    final_route = normalize_internal_path(current_url)

    if html is None:
        node = PageNode(
            final_route=final_route,
            status_code=code,
            element_ids=set(),
            redirect_chain=chain,
        )
        graph.add_page(href, node)
        return node if code is not None else None

    soup = BeautifulSoup(html, "html.parser")
    node = PageNode(
        final_route=final_route,
        status_code=code,
        element_ids={tag["id"] for tag in soup.find_all(id=True)},
        redirect_chain=chain,
        outbound_hrefs=(
            [tag["href"] for tag in soup.find_all("a", href=True)]
            if discover_links else []
        ),
    )
    graph.add_page(href, node)
    return node


# ---------------------------------------------------------------------------
# Link evaluation
# ---------------------------------------------------------------------------

async def evaluate_link(
    ctx: CrawlContext,
    graph: SiteDirectedGraph,
    origin: str,
    href: str,
) -> Optional[LinkEdge]:
    """
    Evaluate a single link — internal or external.

    Internal links are validated against the graph.
    External links are checked via HTTP with retries.
    Skipped links (mailto, tel, etc.) return None.
    """
    kind = classify_link(href, ctx.base_host)
    if kind == "skip":
        return None
    if kind == "external":
        if href not in ctx.ext_check_cache:
            ctx.ext_check_cache[href] = asyncio.ensure_future(
                _check_external_once(ctx, href)
            )
        result = await ctx.ext_check_cache[href]
        return LinkEdge(origin, href, result)

    frag = urlparse(href).fragment or ""
    origin_url = urljoin(ctx.base_url, origin)
    resolved = urljoin(origin_url, href)
    dest_norm = normalize_internal_path(resolved)

    # Fetch destination on demand if not yet in graph
    if not graph.has_page(dest_norm):
        await fetch_page(ctx, dest_norm, graph)

    dest = graph.get_page(dest_norm)

    if dest is None or dest.status_code != 200:
        result = LinkResult(
            status="broken",
            destination=dest_norm,
            redirect_chain=dest.redirect_chain if dest else [],
            resolution_steps="Remove link or update to valid internal path",
        )
        return LinkEdge(origin, href, result)

    dest_route = dest.final_route
    chain = dest.redirect_chain
    is_redirect = dest_norm != dest_route

    # Fragment must exist on destination page
    if frag and frag not in dest.element_ids:
        result = LinkResult(
            status="missing_fragment",
            destination=dest_route,
            redirect_chain=chain,
            resolution_steps=f"Fragment '#{frag}' not found on destination page",
        )
        return LinkEdge(origin, href, result)

    status = "redirect" if is_redirect else "ok"
    dest_display = f"{dest_route}#{frag}" if frag else dest_route
    resolution = f"Remove link or update href to {dest_display}" if is_redirect else ""
    result = LinkResult(
        status=status,
        destination=dest_route,
        fragment=frag,
        redirect_chain=chain,
        resolution_steps=resolution,
    )
    return LinkEdge(origin, href, result)


# ---------------------------------------------------------------------------
# External link checking
# ---------------------------------------------------------------------------

MAX_RETRIES = 6


async def _check_external_once(ctx: CrawlContext, href: str) -> LinkResult:
    """Check an external URL once (shared across all origins that reference it)."""
    domain = urlparse(href).netloc
    if domain not in ctx.ext_domain_locks:
        ctx.ext_domain_locks[domain] = asyncio.Lock()

    if ctx.verbose:
        print(f"  FETCH {href}", file=sys.stderr, flush=True)
    for attempt in range(MAX_RETRIES):
        async with ctx.ext_semaphore:
            async with ctx.ext_domain_locks[domain]:
                result = await _do_external_check(href, ctx.session, ctx.timeout)
        if result.status == "broken" and attempt < MAX_RETRIES - 1:
            code_val = result.redirect_chain[-1][1] if result.redirect_chain else 0
            is_transient = (
                code_val == 0
                or str(code_val) == "429"
                or code_val >= 500
            )
            if is_transient:
                await asyncio.sleep(2 ** attempt)
                continue
        break

    # Fall back to headless browser for 403s
    if result.redirect_chain and result.redirect_chain[-1][1] == 403 and ctx.browser is not None:
        result = await _do_browser_check(ctx.browser, href, ctx.timeout)

    return result


async def _do_external_check(
    href: str,
    session: aiohttp.ClientSession,
    timeout: int,
) -> LinkResult:
    """Perform HTTP check for an external URL, tracking redirects."""
    url = href
    chain: list[list] = []
    max_redirects = 10

    try:
        for _ in range(max_redirects + 1):
            try:
                resp = await session.head(
                    url, allow_redirects=False,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                )
                code = resp.status
            except aiohttp.ClientResponseError:
                resp = await session.get(
                    url, allow_redirects=False,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                )
                code = resp.status

            if code in (405, 403):
                resp = await session.get(
                    url, allow_redirects=False,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                )
                code = resp.status

            chain.append([url, code])

            if 300 <= code < 400:
                location = resp.headers.get("Location")
                if not location:
                    break
                if not location.startswith("http"):
                    parsed = urlparse(url)
                    location = f"{parsed.scheme}://{parsed.netloc}{location}"
                url = location
                continue
            break

        final_code = chain[-1][1] if chain else 0
        final_url = chain[-1][0] if chain else url

        if final_code and 200 <= final_code < 300:
            status = "redirect" if len(chain) > 1 else "ok"
            resolution = f"Remove link or update href to {final_url}" if len(chain) > 1 else ""
            return LinkResult(
                status=status,
                destination=final_url,
                redirect_chain=chain,
                resolution_steps=resolution,
            )

        return LinkResult(
            status="broken",
            destination=final_url,
            redirect_chain=chain,
            resolution_steps=f"HTTP {final_code}; remove link or find replacement URL",
        )

    except Exception as e:
        msg = str(e).replace("\n", "\\n").replace("\r", "")
        return LinkResult(status="broken", destination=url, redirect_chain=chain,
                          resolution_steps=f"{type(e).__name__}: {msg}")


async def _do_browser_check(
    browser: "Browser",
    href: str,
    timeout: int,
) -> LinkResult:
    """Fall back to headless browser for 403 responses."""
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
            return LinkResult(status="ok", destination=final_url,
                              redirect_chain=[[final_url, code]])
        return LinkResult(status="broken", destination=final_url,
                          redirect_chain=[[final_url, code]],
                          resolution_steps=f"HTTP {code} (browser check); remove or replace link")
    except Exception as e:
        msg = str(e).replace("\n", "\\n").replace("\r", "")
        return LinkResult(status="broken", destination=href,
                          resolution_steps=f"Browser check failed: {type(e).__name__}: {msg}")
    finally:
        await page.close()


# ---------------------------------------------------------------------------
# Output streaming
# ---------------------------------------------------------------------------

REPORT_HEADERS = ["status", "origin", "href", "fragment", "code", "redirects", "destination", "resolution steps"]


def format_redirect_chain(chain: list) -> str:
    """Format a redirect chain as '(route, code) -> (route, code) -> ...'."""
    if not chain:
        return "-"
    return " -> ".join("({}, {})".format(route, code) for route, code in chain)


def edge_to_row(edge: LinkEdge) -> list[str]:
    """Convert a LinkEdge to a list of cell strings for tabular output."""
    r = edge.result
    dest_display = r.destination
    if r.fragment:
        dest_display += "#" + r.fragment
    code = str(r.redirect_chain[-1][1]) if r.redirect_chain else "-"
    redirects = format_redirect_chain(r.redirect_chain) if len(r.redirect_chain) > 1 else "-"
    return [
        r.status,
        edge.origin,
        edge.href,
        edge.fragment or "-",
        code,
        redirects,
        dest_display,
        r.resolution_steps or "-",
    ]


class ResultWriter:
    """Collects link results and writes them to stdout and optional output files."""

    _EXT_MAP = {".md": "table", ".csv": "csv"}

    def __init__(self, fmt: str = "csv", output_paths: Optional[list[str]] = None):
        self._fmt = fmt
        self._output_paths = output_paths or []
        self._results: list[LinkEdge] = []

    def write_result(self, edge: LinkEdge) -> None:
        self._results.append(edge)

    def _write_csv(self, file) -> None:
        writer = csv.writer(file)
        writer.writerow(REPORT_HEADERS)
        for edge in self._results:
            row = [cell.replace("\n", "\\n").replace("\r", "") for cell in edge_to_row(edge)]
            writer.writerow(row)

    def _write_md(self, file) -> None:
        def fmt_row(cells: list[str]) -> str:
            return "| " + " | ".join(cells) + " |"
        print(fmt_row(REPORT_HEADERS), file=file)
        print(fmt_row(["---"] * len(REPORT_HEADERS)), file=file)
        for edge in self._results:
            print(fmt_row(edge_to_row(edge)), file=file)

    def _write_to(self, fmt: str, file) -> None:
        if fmt == "csv":
            self._write_csv(file)
        else:
            self._write_md(file)

    def finish(self):
        # Write to stdout only when no output files are specified
        if not self._output_paths:
            self._write_to(self._fmt, sys.stdout)

        # Write to output files
        for path in self._output_paths:
            ext = os.path.splitext(path)[1]
            fmt = self._EXT_MAP.get(ext, "csv")
            with open(path, "w", newline="" if fmt == "csv" else "") as f:
                self._write_to(fmt, f)

        for path in self._output_paths:
            print(f"Results written to {path}", file=sys.stderr)

        counts = {"ok": 0, "missing_fragment": 0, "redirect": 0, "broken": 0}
        broken_origins: set[str] = set()
        frag_origins: set[str] = set()
        for e in self._results:
            s = e.result.status
            counts[s] = counts.get(s, 0) + 1
            if s == "broken":
                broken_origins.add(e.origin)
            elif s == "missing_fragment":
                frag_origins.add(e.origin)

        if counts["broken"]:
            print(
                f"Found {counts['broken']:,} broken links in "
                f"{len(broken_origins)} pages.",
                file=sys.stderr,
            )
        if counts["missing_fragment"]:
            print(
                f"Found {counts['missing_fragment']:,} broken fragments detected "
                f"\u2014 links where the #fragment target ID doesn't exist "
                f"on the destination page.",
                file=sys.stderr,
            )

        sw = max(len(s) for s in counts)
        cw = max(len("{:,}".format(v)) for v in counts.values())
        sw = max(sw, len("Status"))
        cw = max(cw, len("Count"))

        h = "\u2500"
        sbar = h * (sw + 2)
        cbar = h * (cw + 2)

        print("", file=sys.stderr)
        print("  \u250c" + sbar + "\u252c" + cbar + "\u2510", file=sys.stderr)
        print("  \u2502 " + "Status".center(sw) + " \u2502 " + "Count".center(cw) + " \u2502", file=sys.stderr)
        for status, count in counts.items():
            print("  \u251c" + sbar + "\u253c" + cbar + "\u2524", file=sys.stderr)
            print("  \u2502 " + status.ljust(sw) + " \u2502 " + "{:,}".format(count).ljust(cw) + " \u2502", file=sys.stderr)
        print("  \u2514" + sbar + "\u2534" + cbar + "\u2518", file=sys.stderr)

        return counts.get("broken", 0) > 0

    @property
    def results(self) -> list[LinkEdge]:
        return self._results


# ---------------------------------------------------------------------------
# Crawl orchestration
# ---------------------------------------------------------------------------

async def run_crawl(
    base_url: str,
    writer: ResultWriter,
    *,
    concurrency: int,
    timeout: int,
    internal_only: bool,
    use_browser: bool = False,
    verbose: bool = False,
    start_path: str = "/",
) -> SiteDirectedGraph:
    """
    Run the full crawl and link-checking pipeline.

    Owns the HTTP session and optional headless browser lifecycle.
    BFS-crawls all internal pages, then evaluates every discovered link
    (internal and external) against the graph or via HTTP.
    """
    pw_context = None
    browser = None

    try:
        if use_browser:
            pw_context = await async_playwright().start()
            browser = await pw_context.chromium.launch(headless=True)
            print("Headless browser ready for Cloudflare fallback.", file=sys.stderr)
        elif not internal_only and not HAS_PLAYWRIGHT:
            print(
                "Warning: playwright not installed — 403 fallback disabled. "
                "Install with: pip install playwright && playwright install chromium",
                file=sys.stderr,
            )

        graph = SiteDirectedGraph()

        async with aiohttp.ClientSession(
            headers={"User-Agent": "docs-link-checker/1.0"},
            max_field_size=16384,
        ) as session:
            ctx = CrawlContext(
                session=session,
                base_url=base_url,
                base_host=urlparse(base_url).hostname or "",
                timeout=timeout,
                internal_only=internal_only,
                ext_semaphore=asyncio.Semaphore(concurrency),
                browser=browser,
                verbose=verbose,
            )
            print("Crawling site for links...", file=sys.stderr)
            crawled_count = await graph.traverse_bfs(start_path, ctx, writer)
            print(f"  Crawled {crawled_count} pages total.", file=sys.stderr)

        has_broken = writer.finish()
        if has_broken:
            sys.exit(1)
        return graph

    finally:
        if browser:
            await browser.close()
        if pw_context:
            await pw_context.stop()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Crawl a docs site and check all links.",
        epilog="""
examples:
  %(prog)s http://localhost:3000              Check all links
  %(prog)s http://localhost:3000 --internal-only  Skip external URL checks
  %(prog)s http://localhost:3000 --format csv > report.csv
  %(prog)s http://localhost:3000 -o report.csv -o report.md
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    parser.add_argument("url", help="Base URL of the site to check.")

    scope_group = parser.add_argument_group("scope")
    scope_group.add_argument("--internal-only", action="store_true", help="Only report internal link results.")

    perf_group = parser.add_argument_group("performance")
    perf_group.add_argument("--concurrency", type=int, default=10, help="Max concurrent requests (default: 10).")
    perf_group.add_argument("--timeout", type=int, default=10, help="Per-request timeout in seconds (default: 10).")
    perf_group.add_argument("--no-browser", action="store_true", help="Disable headless browser fallback for 403s.")

    parser.add_argument("-v", "--verbose", action="store_true", help="Log each fetch to stderr.")

    parser.add_argument("--format", choices=["table", "csv"], default="csv", dest="fmt",
                        help="Output format for stdout (default: csv).")
    parser.add_argument("-o", "--output", action="append", default=[],
                        help="Write results to file (.csv or .md). Can be repeated.")

    return parser


async def main():
    args = build_parser().parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(name)s: %(message)s",
    )
    parsed = urlparse(args.url)
    base_url = f"{parsed.scheme}://{parsed.netloc}"
    start_path = parsed.path.rstrip("/") or "/"

    use_browser = HAS_PLAYWRIGHT and not args.no_browser and not args.internal_only
    await run_crawl(
        base_url,
        ResultWriter(fmt=args.fmt, output_paths=args.output),
        concurrency=args.concurrency,
        timeout=args.timeout,
        internal_only=args.internal_only,
        use_browser=use_browser,
        verbose=args.verbose,
        start_path=start_path,
    )


if __name__ == "__main__":
    asyncio.run(main())
