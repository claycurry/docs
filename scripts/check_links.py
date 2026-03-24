#!/usr/bin/env python3
"""
check_links.py — validate links across Mintlify docs site.

The script will spawn local Mintlify server, then executes a BFS traversal 
to follow to index links, check their status, and monitor for changes.
Internal links are verified by actually fetching them from the server.
External links are checked via HTTP HEAD/GET with manual redirect tracking.

Results are printed in tree format to stdout by default. The ``--format``
flag controls what goes to stdout (tree, csv, or table). The ``-o`` flag
independently writes results to one or more files, with the format inferred
from the file extension (``.csv`` or ``.md``).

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

A destination includes the URL fragment to indicate the fragment actually exists on the page.

```
ok,/x-api/spaces/introduction,/x-api/fundamentals/data-dictionary#user,user,200,0,/x-api/fundamentals/data-dictionary#user,-
```

When a URL fragment does not exist on the page, we would see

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

    # Export broken-link report as CSV to stdout
    python3 scripts/check_links.py --format csv > report.csv

    # MD table to stdout
    python3 scripts/check_links.py --format table

    # Tree to stdout + CSV and MD to files simultaneously
    python3 scripts/check_links.py -o report.csv -o report.md

    # CSV to stdout + MD to file
    python3 scripts/check_links.py --format csv -o report.md

Exit codes:
    0 — all links healthy
    1 — at least one broken link found
"""

import argparse
import asyncio
import atexit
import csv
import os
import signal
import subprocess
import sys
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Optional, Protocol
from urllib.parse import urljoin, urlparse

import aiohttp
from bs4 import BeautifulSoup

try:
    from playwright.async_api import async_playwright, Browser
    HAS_PLAYWRIGHT = True
except ImportError:
    HAS_PLAYWRIGHT = False


# ---------------------------------------------------------------------------
# Site - Directed Graph structure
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
    fragment: str
    result: Optional[LinkResult]


@dataclass
class PageNode:
    """A node in the link graph: one crawled page."""
    final_route: str
    status_code: Optional[int] = None
    element_ids: set[str] = field(default_factory=set)
    redirect_chain: list[list] = field(default_factory=list)
    outbound_hrefs: list[str] = field(default_factory=list)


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


class SiteDirectedGraph:
    """Graph of pages and links built incrementally during the crawl."""

    def __init__(self):
        self.pages: dict[str, PageNode] = {}
        self.links: list[LinkEdge] = []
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

    def get_links(self, node: PageNode) -> list[str]:
        return node.outbound_hrefs

    def add_link(self, edge: LinkEdge) -> None:
        self.links.append(edge)

    async def traverse_bfs(
        self,
        root_path: str,
        session: aiohttp.ClientSession,
        base_url: str,
        writer: "ResultWriter",
        *,
        base_host: str,
        timeout: int = 10,
        ext_semaphore: Optional[asyncio.Semaphore] = None,
        ext_domain_locks: Optional[dict[str, asyncio.Lock]] = None,
        browser: "Browser | None" = None,
    ) -> int:
        """
        BFS over internal pages, then evaluate all discovered links.

        Phase 1: fetch all reachable internal pages (building the graph).
        Phase 2: evaluate every outbound href in the graph via ``evaluate_link``.

        Returns the number of pages crawled.
        """
        queue: list[str] = [root_path]
        crawled_count = 0

        # Phase 1: BFS — fetch all internal pages
        while queue:
            batch, queue = queue, []
            nodes = await asyncio.gather(*(
                fetch_page(session, path, base_url, self, discover_links=True)
                for path in batch
            ))

            for node in nodes:
                if node is None:
                    continue
                crawled_count += 1
                for href in node.outbound_hrefs:
                    if classify_link(href, base_host) != "internal":
                        continue
                    dest = normalize_internal_path(urljoin(base_url, href))
                    if not self.has_page(dest):
                        queue.append(dest)

        # Phase 2: evaluate every outbound href in the graph
        edges = await asyncio.gather(*(
            evaluate_link(
                session, base_url, base_host, self, origin, href,
                timeout=timeout,
                ext_semaphore=ext_semaphore,
                ext_domain_locks=ext_domain_locks,
                browser=browser,
            )
            for origin, node in self.pages.items()
            for href in node.outbound_hrefs
        ))
        for edge in edges:
            if edge is not None:
                self.links.append(edge)

        for origin in self.pages:
            writer.mark_page_internal_complete(origin)

        return crawled_count


# ---------------------------------------------------------------------------
# Page fetching
# ---------------------------------------------------------------------------

async def fetch_page(
    session: aiohttp.ClientSession,
    href: str,
    base_url: str,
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
    try:
        current_url = urljoin(base_url, href)
        html = None
        chain: list[list] = []  # [[route, status_code], ...]

        for _ in range(11):  # max 10 redirects
            async with session.get(
                current_url,
                allow_redirects=False,
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                current_url = str(resp.url.raw_path) if base_url.rstrip('/').endswith(resp.url.authority) else resp.url
                code = resp.status
                chain.append([current_url, code])

                if 300 <= code < 400:
                    location = resp.headers.get("Location")
                    if not location:
                        break
                    continue

                if code == 200:
                    html = await resp.text()
                    break

        if html is None:
            node = PageNode(
                final_route=chain[-1][0],
                status_code=chain[-1][1],
                element_ids=set(),
                redirect_chain=chain,
            )
            graph.add_page(href, node)
            return node

        soup = BeautifulSoup(html, "html.parser")
        node = PageNode(
            final_route=chain[-1][0],
            status_code=chain[-1][1],
            element_ids={tag["id"] for tag in soup.find_all(id=True)},
            redirect_chain=chain,
            outbound_hrefs=(
                [tag["href"] for tag in soup.find_all("a", href=True)]
                if discover_links else []
            ),
        )
        graph.add_page(href, node)
        return node

    except (aiohttp.ClientError, asyncio.TimeoutError):
        node = PageNode(
            final_route=href,
            status_code=None,
            element_ids=set(),
            redirect_chain=[],
        )
        graph.add_page(href, node)
        return None


# ---------------------------------------------------------------------------
# Link classification
# ---------------------------------------------------------------------------

def normalize_internal_path(href: str) -> str:
    """Normalize an internal URL to a canonical path for deduplication."""
    parsed = urlparse(href)
    return parsed.path.rstrip("/") or "/"


# ---------------------------------------------------------------------------
# Link evaluation
# ---------------------------------------------------------------------------

async def evaluate_link(
    session: aiohttp.ClientSession,
    base_url: str,
    base_host: str,
    graph: SiteDirectedGraph,
    origin: str,
    href: str,
    *,
    timeout: int = 10,
    ext_semaphore: Optional[asyncio.Semaphore] = None,
    ext_domain_locks: Optional[dict[str, asyncio.Lock]] = None,
    browser: "Browser | None" = None,
) -> Optional[LinkEdge]:
    """
    Evaluate a single link — internal or external.

    Internal links are validated against the graph.
    External links are checked via HTTP with retries.
    Skipped links (mailto, tel, etc.) return None.
    """
    kind = classify_link(href, base_host)
    if kind == "skip":
        return None
    if kind == "external":
        return await check_external_link(
            session, origin, href, timeout,
            ext_semaphore or asyncio.Semaphore(1),
            ext_domain_locks if ext_domain_locks is not None else {},
            browser=browser,
        )

    frag = urlparse(href).fragment or ""
    resolved = urljoin(base_url, href)
    dest_norm = normalize_internal_path(resolved)

    # Fetch destination on demand if not yet in graph
    if not graph.has_page(dest_norm):
        await fetch_page(session, dest_norm, base_url, graph)

    dest = graph.get_page(dest_norm)

    # Page doesn't exist or returned error
    if dest is None or dest.status_code != 200:
        result = LinkResult(
            status="broken",
            destination=dest_norm,
            redirect_chain=dest.redirect_chain if dest else [],
            resolution_steps="Remove link or update to valid internal path",
        )
        return LinkEdge(origin, href, frag, result)

    dest_route = dest.final_route
    chain = dest.redirect_chain

    # A redirect only matters if the href's resolved path differs from the
    # destination's final route — i.e. this specific href would redirect.
    is_redirect = dest_norm != dest_route

    # Fragment validation — immediate, never deferred
    if frag:
        if frag not in dest.element_ids:
            result = LinkResult(
                status="missing_fragment",
                destination=dest_route,
                fragment="",
                redirect_chain=chain,
                resolution_steps=f"Fragment '#{frag}' not found on destination page",
            )
            return LinkEdge(origin, href, frag, result)
        # Fragment exists on the destination page
        status = "redirect" if is_redirect else "ok"
        resolution = f"Remove link or update href to {dest_route}#{frag}" if is_redirect else ""
        result = LinkResult(
            status=status,
            destination=dest_route,
            fragment=frag,
            redirect_chain=chain,
            resolution_steps=resolution,
        )
        return LinkEdge(origin, href, frag, result)

    # No fragment — page-level check only
    status = "redirect" if is_redirect else "ok"
    resolution = f"Remove link or update href to {dest_route}" if is_redirect else ""
    result = LinkResult(
        status=status,
        destination=dest_route,
        redirect_chain=chain,
        resolution_steps=resolution,
    )
    return LinkEdge(origin, href, frag, result)


# ---------------------------------------------------------------------------
# Site crawler
# ---------------------------------------------------------------------------

async def crawl_site(
    session: aiohttp.ClientSession,
    base_url: str,
    writer: "ResultWriter",
    *,
    timeout: int = 10,
    ext_semaphore: Optional[asyncio.Semaphore] = None,
    ext_domain_locks: Optional[dict[str, asyncio.Lock]] = None,
    browser: "Browser | None" = None,
) -> SiteDirectedGraph:
    """
    Crawl the site breadth-first starting from "/", building a SiteDirectedGraph.
    Evaluates all discovered links (internal and external) after the BFS.
    """
    base_host = urlparse(base_url).hostname
    graph = SiteDirectedGraph()

    crawled_count = await graph.traverse_bfs(
        "/",
        session,
        base_url,
        writer,
        base_host=base_host or "",
        timeout=timeout,
        ext_semaphore=ext_semaphore,
        ext_domain_locks=ext_domain_locks,
        browser=browser,
    )

    print(f"  Crawled {crawled_count} pages total.", file=sys.stderr)
    return graph


# ---------------------------------------------------------------------------
# External link checking
# ---------------------------------------------------------------------------

MAX_RETRIES = 6


async def check_external_link(
    session: aiohttp.ClientSession,
    origin: str,
    href: str,
    timeout: int,
    semaphore: asyncio.Semaphore,
    domain_locks: dict[str, asyncio.Lock],
    browser: "Browser | None" = None,
) -> LinkEdge:
    """Check a single external URL with retries and per-domain rate limiting."""
    domain = urlparse(href).netloc
    if domain not in domain_locks:
        domain_locks[domain] = asyncio.Lock()

    frag = urlparse(href).fragment or ""

    for attempt in range(MAX_RETRIES):
        async with semaphore:
            async with domain_locks[domain]:
                result = await _do_external_check(href, session, timeout)
        if result.status == "broken" and attempt < MAX_RETRIES - 1:
            code_val = result.redirect_chain[-1][1] if result.redirect_chain else 0
            code_str = str(code_val)
            is_transient = (
                code_val == 0
                or code_str == "429"
                or code_val >= 500
            )
            if is_transient:
                await asyncio.sleep(2 ** attempt)
                continue
        break

    # Fall back to headless browser for 403s
    if result.redirect_chain and result.redirect_chain[-1][1] == 403 and browser is not None:
        result = await _do_browser_check(browser, href, timeout)

    return LinkEdge(origin, href, frag, result)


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

    except asyncio.TimeoutError:
        return LinkResult(status="broken", destination=url, redirect_chain=chain,
                          resolution_steps="Request timed out; verify URL manually")
    except aiohttp.ClientConnectorError:
        return LinkResult(status="broken", destination=url, redirect_chain=chain,
                          resolution_steps="Connection refused; verify URL manually")
    except aiohttp.ClientError as e:
        if "DNS" in str(e) or "resolve" in str(e).lower():
            return LinkResult(status="broken", destination=url, redirect_chain=chain,
                              resolution_steps="Domain does not resolve; remove or replace link")
        return LinkResult(status="broken", destination=url, redirect_chain=chain,
                          resolution_steps=f"{type(e).__name__}; verify URL manually")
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


class ResultStream(Protocol):
    """Common interface for all output streams."""
    def write_result(self, edge: LinkEdge) -> None: ...
    def finish(self) -> None: ...


class TreeStream:
    """Prints broken/missing_fragment results as a tree, one line at a time."""

    def __init__(self):
        self._file = sys.stdout
        self._current_origin: Optional[str] = None
        self._broken_count = 0
        self._frag_count = 0
        self._broken_origins: set[str] = set()
        self._frag_origins: set[str] = set()

    @staticmethod
    def _origin_to_file(origin: str) -> str:
        """Convert a route like '/x-api/overview' to 'x-api/overview.mdx'."""
        f = origin.lstrip("/")
        return f"{f}.mdx" if f else "index.mdx"

    @staticmethod
    def _display_href(edge: LinkEdge) -> str:
        """Truncate an href to its route for tree display."""
        parsed = urlparse(edge.href)
        h = parsed.path or edge.href
        if parsed.fragment:
            h += "#" + parsed.fragment
        return h

    def write_result(self, edge: LinkEdge):
        if edge.result.status not in ("broken", "missing_fragment"):
            return
        origin_file = self._origin_to_file(edge.origin)
        if origin_file != self._current_origin:
            if self._current_origin is not None:
                print("", file=self._file, flush=True)
            self._current_origin = origin_file
            print(origin_file, file=self._file, flush=True)
        print(f" \u23bf  {self._display_href(edge)}", file=self._file, flush=True)
        if edge.result.status == "broken":
            self._broken_count += 1
            self._broken_origins.add(edge.origin)
        else:
            self._frag_count += 1
            self._frag_origins.add(edge.origin)

    def finish(self):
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
    """Streams CSV rows incrementally, flushing after each write."""

    def __init__(self, path: Optional[str] = None):
        if path:
            self._file = open(path, "w", newline="")
            self._owns_file = True
        else:
            self._file = sys.stdout
            self._owns_file = False
        self._writer = csv.writer(self._file)
        self._writer.writerow(REPORT_HEADERS)
        self._file.flush()

    def write_result(self, edge: LinkEdge):
        row = [cell.replace("\n", "\\n").replace("\r", "") for cell in edge_to_row(edge)]
        self._writer.writerow(row)
        self._file.flush()

    def finish(self):
        if self._owns_file:
            self._file.close()


class MdStream:
    """Streams markdown table rows incrementally, flushing after each write."""

    def __init__(self, path: Optional[str] = None):
        if path:
            self._file = open(path, "w")
            self._owns_file = True
        else:
            self._file = sys.stdout
            self._owns_file = False
        self._wrote_header = False

    def _fmt_row(self, cells: list[str]) -> str:
        return "| " + " | ".join(cells) + " |"

    def write_result(self, edge: LinkEdge):
        if not self._wrote_header:
            print(self._fmt_row(REPORT_HEADERS), file=self._file, flush=True)
            print(self._fmt_row(["---"] * len(REPORT_HEADERS)), file=self._file, flush=True)
            self._wrote_header = True
        print(self._fmt_row(edge_to_row(edge)), file=self._file, flush=True)

    def finish(self):
        if self._owns_file:
            self._file.close()


class ResultWriter:
    """Buffer results by origin page and flush only when a page is complete."""

    _FMT_MAP = {"tree": TreeStream, "csv": CsvStream, "table": MdStream}
    _EXT_MAP = {".md": MdStream, ".csv": CsvStream}

    def __init__(self, fmt: str = "tree", output_paths: Optional[list[str]] = None):
        self._streams: list[ResultStream] = [self._FMT_MAP[fmt]()]
        for path in (output_paths or []):
            ext = os.path.splitext(path)[1]
            stream_cls = self._EXT_MAP.get(ext, CsvStream)
            self._streams.append(stream_cls(path))
        self._output_paths = output_paths or []
        self._results: list[LinkEdge] = []
        self._pending_by_origin: dict[str, list[LinkEdge]] = defaultdict(list)
        self._origin_order: list[str] = []
        self._known_origins: set[str] = set()
        self._flushed_origins: set[str] = set()
        self._internal_complete: set[str] = set()
        self._external_expected: dict[str, int] = defaultdict(int)
        self._external_complete: dict[str, int] = defaultdict(int)
        self._seen_external_pairs: set[tuple[str, str]] = set()
        self._internal_phase_done = False
        self._internal_only = False

    def _track_origin(self, origin: str) -> None:
        if origin not in self._known_origins:
            self._known_origins.add(origin)
            self._origin_order.append(origin)

    def note_external_link(self, origin: str, href: str) -> None:
        self._track_origin(origin)
        key = (origin, href)
        if key in self._seen_external_pairs:
            return
        self._seen_external_pairs.add(key)
        self._external_expected[origin] += 1

    def mark_page_internal_complete(self, origin: str) -> None:
        self._track_origin(origin)
        self._internal_complete.add(origin)
        self._flush_ready_pages()

    def complete_internal_phase(self, *, internal_only: bool) -> None:
        self._internal_phase_done = True
        self._internal_only = internal_only
        self._flush_ready_pages()

    def _page_ready(self, origin: str) -> bool:
        if origin in self._flushed_origins or origin not in self._internal_complete:
            return False
        if not self._internal_phase_done:
            return False
        if self._internal_only:
            return True
        return self._external_complete[origin] >= self._external_expected[origin]

    def _flush_ready_pages(self) -> None:
        for origin in self._origin_order:
            if not self._page_ready(origin):
                continue
            for edge in self._pending_by_origin.pop(origin, []):
                for stream in self._streams:
                    stream.write_result(edge)
            self._flushed_origins.add(origin)

    def write_result(self, edge: LinkEdge):
        self._track_origin(edge.origin)
        self._results.append(edge)
        self._pending_by_origin[edge.origin].append(edge)
        self._flush_ready_pages()

    def write_external_result(self, edge: LinkEdge) -> None:
        self.write_result(edge)
        self._external_complete[edge.origin] += 1
        self._flush_ready_pages()

    def finish(self):
        self._flush_ready_pages()
        for s in self._streams:
            s.finish()

        for path in self._output_paths:
            print(f"Results written to {path}", file=sys.stderr)

        counts = {"ok": 0, "missing_fragment": 0, "redirect": 0, "broken": 0}
        for e in self._results:
            s = e.result.status
            counts[s] = counts.get(s, 0) + 1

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
) -> SiteDirectedGraph:
    """
    Run the full crawl and link-checking pipeline.

    Owns the HTTP session and optional headless browser lifecycle.
    First crawl the internal site and evaluate internal links. Then check the
    discovered external links and only flush a page once its required child
    results are complete.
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

        async with aiohttp.ClientSession(
            headers={"User-Agent": "docs-link-checker/1.0"},
            max_field_size=16384,
        ) as session:
            print("Crawling site for links...", file=sys.stderr)
            graph = await crawl_site(
                session, base_url, writer,
                timeout=timeout,
                ext_semaphore=asyncio.Semaphore(concurrency),
                ext_domain_locks={},
                browser=browser,
            )

            writer.complete_internal_phase(internal_only=internal_only)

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
# Server management
# ---------------------------------------------------------------------------

def start_server(port: int, docs_dir: str) -> subprocess.Popen:
    """Launch `npx @mintlify/cli@latest dev` in the background."""
    print(f"Starting Mintlify dev server on port {port}...", file=sys.stderr)
    proc = subprocess.Popen(
        ["npx", "@mintlify/cli@latest", "dev", "--port", str(port)],
        cwd=docs_dir,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        preexec_fn=os.setsid,
    )

    def cleanup():
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except (ProcessLookupError, OSError):
            pass

    atexit.register(cleanup)
    return proc


async def wait_for_server(base_url: str, timeout: int = 120):
    """Block until the server responds with HTTP 200 on the root path."""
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
# CLI
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Crawl a Mintlify docs site and check all links.",
        epilog="""
examples:
  %(prog)s                                  Auto-start server, check everything
  %(prog)s --url http://localhost:3000       Use existing server
  %(prog)s --internal-only                  Skip external URL checks
  %(prog)s --format csv > report.csv        Export as CSV to stdout
  %(prog)s -o report.csv -o report.md       Tree to stdout + CSV and MD to files
  %(prog)s --format csv -o report.md        CSV to stdout + MD to file
        """,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    server_group = parser.add_argument_group("server")
    server_group.add_argument("--url", help="Base URL of an already-running server.")
    server_group.add_argument("--port", type=int, default=3100, help="Port for auto-started server (default: 3100).")
    server_group.add_argument("--dir", default=".", help="Docs directory for the auto-started server.")

    scope_group = parser.add_argument_group("scope")
    scope_group.add_argument("--internal-only", action="store_true", help="Only report internal link results.")

    perf_group = parser.add_argument_group("performance")
    perf_group.add_argument("--concurrency", type=int, default=10, help="Max concurrent requests (default: 10).")
    perf_group.add_argument("--timeout", type=int, default=10, help="Per-request timeout in seconds (default: 10).")
    perf_group.add_argument("--no-browser", action="store_true", help="Disable headless browser fallback for 403s.")

    parser.add_argument("--format", choices=["tree", "table", "csv"], default="tree", dest="fmt",
                        help="Output format for stdout (default: tree).")
    parser.add_argument("-o", "--output", action="append", default=[],
                        help="Write results to file (.csv or .md). Can be repeated.")

    return parser


async def resolve_base_url(args) -> tuple[str, Optional[subprocess.Popen]]:
    """Return (base_url, server_proc). Starts a server if --url was not given."""
    if args.url:
        return args.url.rstrip("/"), None
    base_url = f"http://localhost:{args.port}"
    proc = start_server(args.port, os.path.abspath(args.dir))
    await wait_for_server(base_url)
    return base_url, proc


async def main():
    args = build_parser().parse_args()

    # 1. Server
    base_url, server_proc = await resolve_base_url(args)

    try:
        # 2. Crawl
        use_browser = HAS_PLAYWRIGHT and not args.no_browser and not args.internal_only
        await run_crawl(
            base_url,
            ResultWriter(fmt=args.fmt, output_paths=args.output),
            concurrency=args.concurrency,
            timeout=args.timeout,
            internal_only=args.internal_only,
            use_browser=use_browser,
        )
    finally:
        if server_proc:
            try:
                os.killpg(os.getpgid(server_proc.pid), signal.SIGTERM)
            except (ProcessLookupError, OSError):
                pass


if __name__ == "__main__":
    asyncio.run(main())
