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


class PageNode:
    """A node in the link graph: one **crawled** page."""
    final_route: str                 # normalized path (no fragments) after following all redirects
    status_code: int               # http
    element_ids: set[str]          # all id="" attribute values in the HTML; used for #fragment validation
    outbound_links: list[str]      # raw href strings (fragment included) found on this page

    def __init__(self, final_route, status_code = None, element_ids = None, outbound_links = None):
        self.final_route = final_route
        self.status_code = status_code
        self.element_ids = element_ids
        self.outbound_links = outbound_links

    def hydrate_page(self):
        node = fetch_page()


    def get_status_code(self):
        if self.status_code is None:
            self.hydrate_page() 


    def get_neighbors(self):
        if self.outbound_links is not None:
            return self.outbound_links


class LinkResult:
    """The directed edge represeting the outcome of checking a single link."""
    origin: PageNode         # normalized route of the page where the href was found
    destination: PageNode         # final_route of the terminal page the link resolves to
    href: str                # raw href attribute value from the <a>, including #fragment portion
    
    redirect_chain: list = field(default_factory=list)  # list of [route, status_code] pairs per hop
    resolution_message: str = ""  # human-readable fix suggestion; "" when healthy

    def get_fragment(self):
        href_fragment = urlparse(self.href).fragment
        dest_fragments = self.destination.element_ids
        return href_fragment if href_fragment in dest_fragments else ""

    def classify_link(href: str, base_host: str) -> str:
        """Classify a link as 'internal', 'external', or 'skip'."""
        if not href:
            return "skip"
        parsed = urlparse(href)
        if parsed.scheme in ("http", "https"):
            if parsed.hostname == base_host:
                return "internal"
            else:
                return "external"
        else:
            return "skip"
        

class SiteDirectedGraph:
    """Graph of pages and links built incrementally during the crawl."""

    def __init__(self):
        self.pages: dict[str, PageNode] = {}  # for evaluating to a PageNode
        self.links: set[LinkResult] = {} # 

    def has_page(self, route: str) -> bool:
        return route in self.pages

    def get_page(self, route: str) -> Optional[PageNode]:
        return self.pages.get(route)
    
    def get_links(self, node: PageNode):
        if (PageNode.outbound_links):
            return PageNode.outbound_links
        
    def traverse_bfs(
            self, 
            root_url: str,
            base_url: str, # decides the children PageNodes to be followed 

            ):

        if root_url not in self.pages:
            self.pages[root_url] = PageNode(root_url)

        visited = []
        to_visit = [root_url]

        while to_visit.count > 0:
            page = to_visit.pop()
            if page in visited:
                continue
            visited.insert(page)


# ---------------------------------------------------------------------------
# Page fetching
# ---------------------------------------------------------------------------

async def fetch_page(
    session: aiohttp.ClientSession,
    href: str,
    base_url: str,
    semaphore: asyncio.Semaphore,
    graph: SiteDirectedGraph,
    page_soups: dict[str, BeautifulSoup],
) -> Optional[PageNode]:
    """
    Fetch a page, parse its HTML, and add a PageNode to the graph.

    Follows redirects manually (up to 10 hops) to capture the redirect chain.
    Collects element IDs for fragment validation. Caches the parsed soup in
    page_soups so process_page can reuse it for outbound link discovery.

    Returns the PageNode, or None if the page is unreachable.
    Does NOT discover outbound links — that's the caller's job.
    """

    # Already fetched (e.g. on-demand for fragment check)
    try:
        async with semaphore:
            current_url = urljoin(base_url, href)
            html = None
            chain: list[list] = []  # [[route, status_code], ...]

            # TODO: wrap this inside threadpool

            for _ in range(11):  # max 10 redirects
                async with session.get(
                    current_url,
                    allow_redirects=False,
                    timeout=aiohttp.ClientTimeout(total=10),
                ) as resp:
                    code = resp.status
                    route = normalize_internal_path(current_url)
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

            final_route = normalize_internal_path(current_url)

            if html is None:
                # Page is broken — still register it so we don't re-fetch
                node = PageNode(
                    final_route=final_route, 
                    element_ids=set(), 
                    redirect_chain=chain, 
                    outbound_links=[]
                )
                graph.add_page(node)
                
                
                # Also register under the original norm if it differs (redirect)
                if norm != final_route:
                    graph.pages[norm] = node
                return None

            soup = BeautifulSoup(html, "html.parser")
            element_ids = {tag["id"] for tag in soup.find_all(id=True)}

            node = PageNode(
                final_route=final_route, 
                element_ids=element_ids, 
                redirect_chain=chain,                 
                outbound_links=None
            )


            graph.add_page(node)
            if norm != final_route:
                graph.pages[norm] = node
            page_soups[final_route] = soup
            return node

    except (aiohttp.ClientError, asyncio.TimeoutError):
        node = PageNode(
            final_route=norm, 
            element_ids=set(), 
            redirect_chain=[], 
            outbound_links=[]
        )
        graph.add_page(node)
        return None


# ---------------------------------------------------------------------------
# Link classification
# ---------------------------------------------------------------------------

def normalize_internal_path(href: str) -> str:
    """Normalize an internal URL to a canonical path for deduplication."""
    parsed = urlparse(href)
    return parsed.path.rstrip("/") or "/"


# ---------------------------------------------------------------------------
# Internal link evaluation
# ---------------------------------------------------------------------------

async def evaluate_internal_link(
    session: aiohttp.ClientSession,
    base_url: str,
    graph: SiteDirectedGraph,
    semaphore: asyncio.Semaphore,
    page_soups: dict[str, BeautifulSoup],
    origin: str,
    href: str,
    frag: str,
) -> LinkEdge:
    """
    Evaluate a single internal link. If the destination page hasn't been
    crawled yet, fetch it on demand so fragment validation is immediate.
    """
    resolved = urljoin(base_url, href)
    dest_norm = normalize_internal_path(resolved)

    # Fetch destination on demand if not yet in graph
    if not graph.has_page(dest_norm):
        await fetch_page(session, base_url, dest_norm, semaphore, graph, page_soups)

    dest = graph.get_page(dest_norm)

    # Page doesn't exist or returned error
    if dest is None or (dest.element_ids == set() and dest_norm not in page_soups):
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
    concurrency: int,
    writer: "ResultWriter",
    on_external_link=None,
    external_only: bool = False,
) -> SiteDirectedGraph:
    """
    Crawl the site breadth-first starting from "/", building a SiteDirectedGraph.

    Internal links are evaluated inline as each page is crawled, streaming
    results to the writer immediately. External links are handed off via
    the on_external_link callback for concurrent checking.
    """
    base_host = urlparse(base_url).hostname
    graph = SiteDirectedGraph()
    page_soups: dict[str, BeautifulSoup] = {}

    visited: set[str] = set()
    queue: asyncio.Queue[str] = asyncio.Queue()
    queue.put_nowait("/")
    visited.add("/")

    semaphore = asyncio.Semaphore(concurrency)
    crawled_count = 0
    seen_internal: set[tuple[str, str]] = set()

    async def process_page(path: str):
        nonlocal crawled_count

        norm = normalize_internal_path(urljoin(base_url, path))

        # Fetch page (may have been fetched on demand already)
        node = await fetch_page(session, base_url, path, semaphore, graph, page_soups)
        if node is None:
            return

        crawled_count += 1
        effective_origin = node.final_route

        # Get the cached soup for outbound link discovery
        soup = page_soups.get(effective_origin)
        if soup is None:
            return

        # Collect internal links to evaluate in parallel
        internal_links: list[tuple[str, str]] = []  # (raw_href, frag)
        for tag in soup.find_all("a", href=True):
            if writer.limit_reached:
                break

            raw_href = tag["href"]
            kind = classify_link(raw_href, base_host)
            if kind == "skip":
                continue

            frag = urlparse(raw_href).fragment or ""

            if kind == "internal" and not external_only:
                key = (effective_origin, raw_href)
                if key in seen_internal:
                    continue
                seen_internal.add(key)
                internal_links.append((raw_href, frag))

                # Enqueue destination for BFS if not yet visited
                resolved = urljoin(base_url, raw_href)
                dest_norm = normalize_internal_path(resolved)
                if dest_norm not in visited:
                    visited.add(dest_norm)
                    queue.put_nowait(dest_norm)

            elif kind == "external" and on_external_link:
                on_external_link(effective_origin, raw_href)

        # Evaluate all internal links from this page in parallel
        if internal_links:
            edges = await asyncio.gather(*(
                evaluate_internal_link(
                    session, base_url, graph, semaphore, page_soups,
                    effective_origin, href, frag,
                )
                for href, frag in internal_links
            ))
            for edge in edges:
                node.outbound_links.append(edge)
                writer.write_result(edge)

    # BFS: process pages in waves
    while not queue.empty():
        if writer.limit_reached:
            break
        batch = []
        while not queue.empty():
            batch.append(queue.get_nowait())
        await asyncio.gather(*(process_page(p) for p in batch))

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


class _TabularMixin:
    """Shared formatting logic for CSV and Markdown table streams."""

    @staticmethod
    def _format_redirect_chain(chain: list) -> str:
        """Format a redirect chain as '(route, code) -> (route, code) -> ...'."""
        if not chain:
            return "-"
        return " -> ".join("({}, {})".format(route, code) for route, code in chain)

    @staticmethod
    def _edge_to_row(edge: LinkEdge) -> list[str]:
        """Convert a LinkEdge to a list of cell strings for tabular output."""
        r = edge.result
        dest_display = r.destination
        if r.fragment:
            dest_display += "#" + r.fragment
        code = str(r.redirect_chain[-1][1]) if r.redirect_chain else "-"
        redirects = _TabularMixin._format_redirect_chain(r.redirect_chain) if len(r.redirect_chain) > 1 else "-"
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


class CsvStream(_TabularMixin):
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
        row = [cell.replace("\n", "\\n").replace("\r", "") for cell in self._edge_to_row(edge)]
        self._writer.writerow(row)
        self._file.flush()

    def finish(self):
        if self._owns_file:
            self._file.close()


class MdStream(_TabularMixin):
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
        print(self._fmt_row(self._edge_to_row(edge)), file=self._file, flush=True)

    def finish(self):
        if self._owns_file:
            self._file.close()


class ResultWriter:
    """Multiplexes results to one or more output streams."""

    def __init__(self, streams: list[ResultStream], limit: int = 0):
        self._streams = streams
        self._results: list[LinkEdge] = []
        self._limit = limit

    @property
    def limit_reached(self) -> bool:
        return self._limit > 0 and len(self._results) >= self._limit

    def write_result(self, edge: LinkEdge):
        if self.limit_reached:
            return
        self._results.append(edge)
        for s in self._streams:
            s.write_result(edge)

    def finish(self):
        for s in self._streams:
            s.finish()

    @property
    def results(self) -> list[LinkEdge]:
        return self._results


# ---------------------------------------------------------------------------
# Crawl orchestration
# ---------------------------------------------------------------------------

async def run_crawl(
    session: aiohttp.ClientSession,
    base_url: str,
    writer: ResultWriter,
    *,
    concurrency: int,
    timeout: int,
    internal_only: bool,
    external_only: bool,
    browser=None,
) -> SiteDirectedGraph:
    """
    Run the full crawl and link-checking pipeline.

    Internal links are evaluated inline during the crawl, streaming results
    immediately. External links are checked concurrently and drained as they
    complete.
    """
    ext_semaphore = asyncio.Semaphore(concurrency)
    ext_domain_locks: dict[str, asyncio.Lock] = {}
    ext_futures: dict[str, asyncio.Task] = {}
    ext_href_origins: dict[str, list[str]] = defaultdict(list)

    def on_external_link(origin: str, href: str):
        ext_href_origins[href].append(origin)
        if href not in ext_futures and not internal_only:
            ext_futures[href] = asyncio.ensure_future(
                check_external_link(
                    session, origin, href,
                    timeout, ext_semaphore, ext_domain_locks,
                    browser=browser,
                )
            )

    seen_external: set[tuple[str, str]] = set()
    crawl_done = asyncio.Event()

    async def drain_external_results():
        drained: set[str] = set()
        while True:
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
                    edge = LinkEdge(
                        origin=origin,
                        href=template.href,
                        fragment=template.fragment,
                        result=template.result,
                    )
                    writer.write_result(edge)
            if crawl_done.is_set() and len(drained) == len(ext_futures):
                break
            await asyncio.sleep(0.5)

    drainer = asyncio.ensure_future(drain_external_results())

    print("Crawling site for links...", file=sys.stderr)
    graph = await crawl_site(
        session, base_url, concurrency, writer,
        on_external_link=on_external_link,
        external_only=external_only,
    )
    crawl_done.set()

    if not internal_only and ext_futures:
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

    return graph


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
    scope_group.add_argument("--external-only", action="store_true", help="Only report external link results.")
    scope_group.add_argument("--internal-only", action="store_true", help="Only report internal link results.")

    perf_group = parser.add_argument_group("performance")
    perf_group.add_argument("--concurrency", type=int, default=10, help="Max concurrent requests (default: 10).")
    perf_group.add_argument("--timeout", type=int, default=10, help="Per-request timeout in seconds (default: 10).")
    perf_group.add_argument("--no-browser", action="store_true", help="Disable headless browser fallback for 403s.")

    parser.add_argument("--format", choices=["tree", "table", "csv"], default="tree", dest="fmt",
                        help="Output format for stdout (default: tree).")
    parser.add_argument("-o", "--output", action="append", default=[],
                        help="Write results to file (.csv or .md). Can be repeated.")
    parser.add_argument("--limit", type=int, default=30000,
                        help="Max link results to emit (default: 30000, 0=unlimited).")

    return parser


async def main():
    args = build_parser().parse_args()

    streams: list[ResultStream] = []

    # stdout stream based on --format
    fmt_map = {"tree": TreeStream, "csv": CsvStream, "table": MdStream}
    streams.append(fmt_map[args.fmt]())

    # file streams from -o (format inferred from extension)
    for path in args.output:
        if path.endswith(".md"):
            streams.append(MdStream(path))
        else:
            streams.append(CsvStream(path))

    writer = ResultWriter(streams, limit=args.limit)

    server_proc = None
    if args.url:
        base_url = args.url.rstrip("/")
    else:
        base_url = f"http://localhost:{args.port}"
        server_proc = start_server(args.port, os.path.abspath(args.dir))
        await wait_for_server(base_url)

    use_browser = HAS_PLAYWRIGHT and not args.no_browser and not args.internal_only
    pw_context = None
    browser = None

    try:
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

        async with aiohttp.ClientSession(
            headers={"User-Agent": "docs-link-checker/1.0"},
            max_field_size=16384,
        ) as session:
            graph = await run_crawl(
                session, base_url, writer,
                concurrency=args.concurrency,
                timeout=args.timeout,
                internal_only=args.internal_only,
                external_only=args.external_only,
                browser=browser,
            )

        writer.finish()

        for path in args.output:
            print(f"Results written to {path}", file=sys.stderr)

        counts = {"ok": 0, "missing_fragment": 0, "redirect": 0, "broken": 0}
        for e in writer.results:
            s = e.result.status
            counts[s] = counts.get(s, 0) + 1

        # Print summary table
        sw = max(len(s) for s in counts)
        cw = max(len("{:,}".format(v)) for v in counts.values())
        sw = max(sw, len("Status"))
        cw = max(cw, len("Count"))

        h = "\u2500"  # ─
        sbar = h * (sw + 2)
        cbar = h * (cw + 2)

        print("", file=sys.stderr)
        print("  \u250c" + sbar + "\u252c" + cbar + "\u2510", file=sys.stderr)
        print("  \u2502 " + "Status".center(sw) + " \u2502 " + "Count".center(cw) + " \u2502", file=sys.stderr)
        for status, count in counts.items():
            print("  \u251c" + sbar + "\u253c" + cbar + "\u2524", file=sys.stderr)
            print("  \u2502 " + status.ljust(sw) + " \u2502 " + "{:,}".format(count).ljust(cw) + " \u2502", file=sys.stderr)
        print("  \u2514" + sbar + "\u2534" + cbar + "\u2518", file=sys.stderr)

        if counts.get("broken", 0) > 0:
            sys.exit(1)

    finally:
        if browser:
            await browser.close()
        if pw_context:
            await pw_context.stop()
        if server_proc:
            try:
                os.killpg(os.getpgid(server_proc.pid), signal.SIGTERM)
            except (ProcessLookupError, OSError):
                pass


if __name__ == "__main__":
    asyncio.run(main())
