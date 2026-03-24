import { expect, test } from "@playwright/test";
import type { Page, Request, Response } from "@playwright/test";

/**
 * check_links.ts - Playwright-based link graph validator for a Mintlify docs site.
 *
 * Crawls all internal pages via BFS starting from baseURL. For each page:
 *   1. Navigates with Playwright (full DOM render, capturing JS-generated IDs)
 *   2. Extracts all <a href="..."> using locator.all()
 *   3. Collects all element IDs for fragment validation
 *   4. Deduplicates hrefs per-page using a Set
 *
 * Constructs a SiteDirectedGraph where:
 *   - Nodes = crawled pages (route, statusCode, elementIds, outboundHrefs)
 *   - Edges = links between pages (origin -> href)
 *
 * Validation:
 *   - Internal links: page must exist (200) and fragment must match an element ID
 *   - Deduplication: each unique internal path is fetched once; duplicate hrefs are collapsed
 *   - Skips: mailto:, tel:, javascript:, empty hrefs
 *   - Fragment-only links (#foo) validated against the current page's element IDs
 *
 * Prerequisites:
 *   npm install
 *   npx playwright install chromium
 *   npx mintlify dev   (site must be running)
 *
 * Usage:
 *   npx playwright test scripts/check_links.ts
 *   BASE_URL=http://localhost:3000 npx playwright test scripts/check_links.ts
 *
 * Note:
 *   Some Playwright versions only auto-discover *.spec.* / *.test.* files.
 *   If this file is skipped by your runner, point Playwright at it with a
 *   config that sets testMatch to scripts/check_links.ts.
 */

interface PageNode {
  finalRoute: string;
  statusCode: number | null;
  elementIds: Set<string>;
  redirectChain: Array<[string, number]>;
  outboundHrefs: Set<string>;
}

type LinkKind = "internal" | "external" | "skip";

const DEFAULT_BASE_URL = "http://localhost:3000";
const SKIPPED_INTERNAL_PREFIXES = ["/api/", "/_next/", "/images/", "/img/", "/static/"];
const SKIPPED_INTERNAL_EXTENSIONS = new Set([
  ".json",
  ".txt",
  ".xml",
  ".pdf",
  ".zip",
  ".png",
  ".jpg",
  ".jpeg",
  ".gif",
  ".svg",
  ".webp",
  ".ico",
]);

function classifyLink(href: string, baseHost: string): LinkKind {
  if (!href) {
    return "skip";
  }

  const trimmed = href.trim();
  if (!trimmed) {
    return "skip";
  }

  if (
    trimmed.startsWith("/") ||
    trimmed.startsWith("./") ||
    trimmed.startsWith("../") ||
    trimmed.startsWith("#") ||
    trimmed.startsWith("?")
  ) {
    return "internal";
  }

  if (!/^[a-zA-Z][a-zA-Z\d+.-]*:/.test(trimmed) && !trimmed.startsWith("//")) {
    return "internal";
  }

  let parsed: URL;
  try {
    parsed = new URL(trimmed, "http://placeholder.local");
  } catch {
    return "skip";
  }

  if (parsed.protocol === "mailto:" || parsed.protocol === "tel:" || parsed.protocol === "javascript:") {
    return "skip";
  }

  if (parsed.protocol === "http:" || parsed.protocol === "https:") {
    return parsed.hostname === baseHost ? "internal" : "external";
  }

  return "skip";
}

function normalizeInternalPath(href: string): string {
  const parsed = new URL(href, DEFAULT_BASE_URL);
  return parsed.pathname.replace(/\/+$/, "") || "/";
}

async function buildRedirectChain(
  response: Response | null,
  baseURL: string,
): Promise<Array<[string, number]>> {
  if (!response) {
    return [];
  }

  const chain: Array<[string, number]> = [];
  const requests: Request[] = [];
  let request: Request | null = response.request();

  while (request) {
    requests.push(request);
    request = request.redirectedFrom();
  }

  requests.reverse();

  for (const item of requests) {
    const itemResponse = await item.response();
    const route = normalizeAgainstBase(item.url(), baseURL);
    chain.push([route, itemResponse?.status() ?? 0]);
  }

  return chain;
}

function normalizeAgainstBase(href: string, baseURL: string): string {
  const resolved = new URL(href, baseURL);
  return normalizeInternalPath(resolved.toString());
}

function shouldCheckInternalHref(href: string, originRoute: string, baseURL: string): boolean {
  const resolved = new URL(href, new URL(originRoute, baseURL));
  const pathname = normalizeInternalPath(resolved.toString());

  if (SKIPPED_INTERNAL_PREFIXES.some((prefix) => pathname === prefix.slice(0, -1) || pathname.startsWith(prefix))) {
    return false;
  }

  const lastSegment = pathname.split("/").pop() ?? "";
  const extensionMatch = /\.[a-z0-9]+$/i.exec(lastSegment);
  if (!extensionMatch) {
    return true;
  }

  return !SKIPPED_INTERNAL_EXTENSIONS.has(extensionMatch[0].toLowerCase());
}

class SiteDirectedGraph {
  pages = new Map<string, PageNode>();
  routeAliases = new Map<string, string>();

  hasPage(route: string): boolean {
    const normalized = normalizeInternalPath(route);
    const canonical = this.routeAliases.get(normalized) ?? normalized;
    return this.pages.has(canonical);
  }

  getPage(route: string): PageNode | undefined {
    const normalized = normalizeInternalPath(route);
    const canonical = this.routeAliases.get(normalized) ?? normalized;
    return this.pages.get(canonical);
  }

  addPage(requestedRoute: string, node: PageNode): PageNode {
    const requested = normalizeInternalPath(requestedRoute);
    const canonical = normalizeInternalPath(node.finalRoute);
    this.pages.set(canonical, node);
    this.routeAliases.set(requested, canonical);
    this.routeAliases.set(canonical, canonical);
    return node;
  }
}

async function fetchPage(
  page: Page,
  href: string,
  baseURL: string,
  graph: SiteDirectedGraph,
): Promise<PageNode | null> {
  if (graph.hasPage(href)) {
    return graph.getPage(href) ?? null;
  }

  const targetURL = new URL(href, baseURL).toString();

  let response: Response | null = null;
  let redirectChain: Array<[string, number]> = [];
  try {
    response = await page.goto(targetURL, { waitUntil: "networkidle" });
    redirectChain = await buildRedirectChain(response, baseURL);
  } catch {
    const failedNode: PageNode = {
      finalRoute: normalizeAgainstBase(targetURL, baseURL),
      statusCode: null,
      elementIds: new Set<string>(),
      redirectChain: [],
      outboundHrefs: new Set<string>(),
    };
    graph.addPage(href, failedNode);
    return null;
  }

  const finalURL = page.url();
  const linkLocators = await page.locator("a[href]").all();
  const outboundHrefs = new Set<string>();

  for (const locator of linkLocators) {
    const rawHref = (await locator.getAttribute("href"))?.trim();
    if (!rawHref) {
      continue;
    }
    outboundHrefs.add(rawHref);
  }

  const idLocators = await page.locator("[id]").all();
  const elementIds = new Set<string>();

  for (const locator of idLocators) {
    const id = (await locator.getAttribute("id"))?.trim();
    if (id) {
      elementIds.add(id);
    }
  }

  const node: PageNode = {
    finalRoute: normalizeAgainstBase(finalURL, baseURL),
    statusCode: response?.status() ?? null,
    elementIds,
    redirectChain,
    outboundHrefs,
  };

  graph.addPage(href, node);
  return node;
}

test("All internal links are valid and fragments resolve", async ({ page }) => {
  test.setTimeout(600_000); // 10 minutes for full BFS crawl
  const baseURL = process.env.BASE_URL ?? DEFAULT_BASE_URL;
  const baseHost = new URL(baseURL).hostname;
  const graph = new SiteDirectedGraph();
  const queue: string[] = ["/"];
  const enqueued = new Set<string>(["/"]);

  while (queue.length > 0) {
    const route = queue.shift();
    if (!route) {
      continue;
    }

    const node = await fetchPage(page, route, baseURL, graph);
    if (!node) {
      continue;
    }

    if (graph.pages.size % 10 === 0) {
      console.log(`  Visited ${graph.pages.size} pages...`);
    }

    for (const href of node.outboundHrefs) {
      const kind = classifyLink(href, baseHost);
      if (kind !== "internal") {
        continue;
      }
      if (!shouldCheckInternalHref(href, node.finalRoute, baseURL)) {
        continue;
      }

      let destination: string;
      try {
        const originURL = new URL(node.finalRoute, baseURL);
        destination = normalizeInternalPath(new URL(href, originURL).toString());
      } catch {
        continue;
      }

      if (!enqueued.has(destination)) {
        enqueued.add(destination);
        queue.push(destination);
      }
    }
  }

  for (const [route, node] of graph.pages) {
    for (const href of node.outboundHrefs) {
      const kind = classifyLink(href, baseHost);
      if (kind !== "internal") {
        continue;
      }
      if (!shouldCheckInternalHref(href, route, baseURL)) {
        continue;
      }

      let resolvedURL: URL;
      try {
        resolvedURL = new URL(href, new URL(route, baseURL));
      } catch {
        continue;
      }

      const fragment = resolvedURL.hash.slice(1);
      const destinationRoute = normalizeInternalPath(resolvedURL.toString());

      const destinationNode = graph.getPage(destinationRoute);
      if (!destinationNode || destinationNode.statusCode !== 200) {
        expect.soft(
          destinationNode?.statusCode ?? null,
          `[broken] ${route} -> ${href} (resolved to ${destinationRoute})`,
        ).toBe(200);
        continue;
      }

      if (fragment && !destinationNode.elementIds.has(fragment)) {
        expect.soft(
          destinationNode.elementIds.has(fragment),
          `[missing fragment] ${route} -> ${href} (#${fragment} not found on ${destinationNode.finalRoute})`,
        ).toBeTruthy();
      }
    }
  }
});
