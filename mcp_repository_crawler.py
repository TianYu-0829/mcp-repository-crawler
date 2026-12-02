#!/usr/bin/env python3
"""Crawl three MCP directories and emit directly executable git clone commands.

Sources:
  * https://github.com/mcp
  * https://mcp.so/servers
  * https://www.pulsemcp.com/servers

Destination directories use the requested ``developer_project`` convention.
The crawler keeps JSONL checkpoints and can be stopped and resumed safely.
"""

from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import csv
import html
import json
import math
import re
import shlex
import sys
import threading
import time
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable
from urllib.parse import parse_qs, quote, urljoin, urlparse

import requests
from bs4 import BeautifulSoup


GITHUB_REGISTRY = "https://github.com/mcp"
MCP_SO = "https://mcp.so"
PULSE = "https://www.pulsemcp.com"
USER_AGENT = "Mozilla/5.0 (compatible; MCPRepositoryCrawler/1.0; +https://github.com/mcp)"
GITHUB_RESERVED = {
    "about", "apps", "collections", "contact", "customer-stories", "enterprise",
    "events", "explore", "features", "issues", "login", "marketplace", "new",
    "notifications", "orgs", "pricing", "pulls", "search", "security", "settings",
    "site", "sponsors", "topics", "trending",
}
_thread_local = threading.local()


@dataclass(frozen=True)
class DetailResult:
    source_url: str
    repository_url: str | None
    error: str | None = None


def configure_console() -> None:
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure:
            reconfigure(encoding="utf-8", errors="replace")


def http_session() -> requests.Session:
    value = getattr(_thread_local, "session", None)
    if value is None:
        value = requests.Session()
        value.headers.update({
            "User-Agent": USER_AGENT,
            "Accept": "text/html,application/xhtml+xml,application/json",
            "Accept-Language": "en-US,en;q=0.8",
        })
        _thread_local.session = value
    return value


def fetch_text(url: str, *, retries: int, timeout: float) -> str:
    last_error: Exception | None = None
    for attempt in range(retries + 1):
        try:
            response = http_session().get(url, timeout=timeout)
            response.raise_for_status()
            return response.text
        except requests.RequestException as exc:
            last_error = exc
            if attempt < retries:
                time.sleep(min(2**attempt, 12))
    raise RuntimeError(f"GET {url} failed after {retries + 1} attempts: {last_error}")


def normalize_github_repo(value: str | None) -> str | None:
    """Normalize a GitHub repo or repo subpath URL to https://github.com/owner/repo."""
    if not value:
        return None
    raw = html.unescape(value.strip()).rstrip("。.,;:!?)\"'")
    if raw.startswith("git@github.com:"):
        raw = "https://github.com/" + raw.removeprefix("git@github.com:")
    parsed = urlparse(raw)
    if parsed.scheme not in {"http", "https"} or parsed.netloc.casefold() not in {"github.com", "www.github.com"}:
        return None
    parts = [part for part in parsed.path.split("/") if part]
    if len(parts) < 2 or parts[0].casefold() in GITHUB_RESERVED:
        return None
    owner, repo = parts[0], parts[1]
    if repo.endswith(".git"):
        repo = repo[:-4]
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", owner) or not re.fullmatch(r"[A-Za-z0-9_.-]+", repo):
        return None
    return f"https://github.com/{quote(owner, safe='-._')}/{quote(repo, safe='-._')}"


def destination_name(repository_url: str) -> str:
    owner, repo = urlparse(repository_url).path.strip("/").split("/")[:2]
    return f"{owner}_{repo}"


def clone_command(repository_url: str) -> str:
    return f"git clone {repository_url} {destination_name(repository_url)}"


def append_jsonl(path: Path, items: Iterable[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as handle:
        for item in items:
            handle.write(json.dumps(item, ensure_ascii=False, separators=(",", ":")) + "\n")
        handle.flush()


def read_jsonl(path: Path, key: str) -> dict[str, dict[str, object]]:
    values: dict[str, dict[str, object]] = {}
    if not path.exists():
        return values
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, 1):
            if not line.strip():
                continue
            try:
                item = json.loads(line)
                values[str(item[key])] = item
            except Exception as exc:
                print(f"Warning: ignored malformed {path}:{line_number}: {exc}", file=sys.stderr)
    return values


def github_registry_page(page: int, retries: int, timeout: float) -> tuple[list[str], int, int]:
    url = GITHUB_REGISTRY if page == 1 else f"{GITHUB_REGISTRY}?page={page}"
    document = fetch_text(url, retries=retries, timeout=timeout)
    match = re.search(
        r'<script type="application/json" data-target="react-app\.embeddedData">(.*?)</script>',
        document,
        re.S,
    )
    if not match:
        raise RuntimeError(f"GitHub embedded registry data missing on page {page}")
    data = json.loads(match.group(1))["payload"]["mcpRegistryRoute"]["serversData"]
    repos: list[str] = []
    for server in data["servers"]:
        repository = server.get("repository") or {}
        repo = normalize_github_repo(repository.get("url") or server.get("url"))
        if repo:
            repos.append(repo)
    metadata = data["metadata"]
    return repos, int(metadata["total_pages"]), int(metadata["total"])


def crawl_github_registry(work_dir: Path, workers: int, retries: int, timeout: float) -> tuple[set[str], dict[str, object]]:
    print("[GitHub Registry] Reading page 1...", flush=True)
    first, total_pages, total_entries = github_registry_page(1, retries, timeout)
    repos = set(first)
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(workers, max(1, total_pages - 1))) as pool:
        futures = [pool.submit(github_registry_page, page, retries, timeout) for page in range(2, total_pages + 1)]
        for index, future in enumerate(concurrent.futures.as_completed(futures), 1):
            page_repos, _, _ = future.result()
            repos.update(page_repos)
            if index % 10 == 0 or index == len(futures):
                print(f"[GitHub Registry] Pages {index + 1}/{total_pages}", flush=True)
    return repos, {
        "source": GITHUB_REGISTRY,
        "server_entries": total_entries,
        "pages": total_pages,
        "unique_github_repositories": len(repos),
    }


def parse_mcp_so_list(document: str) -> tuple[set[str], int, int | None]:
    soup = BeautifulSoup(document, "html.parser")
    urls: set[str] = set()
    pages = [1]
    for anchor in soup.select("a[href]"):
        href = html.unescape(anchor.get("href", ""))
        parsed = urlparse(urljoin(MCP_SO, href))
        if parsed.netloc.casefold() == "mcp.so" and re.fullmatch(r"/servers/[^/]+", parsed.path.rstrip("/")):
            urls.add(f"{MCP_SO}{parsed.path.rstrip('/')}")
        if parsed.path.rstrip("/") == "/servers":
            for value in parse_qs(parsed.query).get("page", []):
                if value.isdigit():
                    pages.append(int(value))
    total_match = re.search(r"\btotal\s*:\s*(\d+)\s*,\s*page\s*:", document)
    total = int(total_match.group(1)) if total_match else None
    return urls, max(pages), total


def mcp_so_list_page(page: int, retries: int, timeout: float) -> tuple[set[str], int, int | None]:
    url = f"{MCP_SO}/servers?sort=name" + (f"&page={page}" if page > 1 else "")
    return parse_mcp_so_list(fetch_text(url, retries=retries, timeout=timeout))


def mcp_so_detail(url: str, retries: int, timeout: float) -> DetailResult:
    try:
        soup = BeautifulSoup(fetch_text(url, retries=retries, timeout=timeout), "html.parser")
        for anchor in soup.select("a[href]"):
            if anchor.get_text(" ", strip=True).casefold() == "repository":
                repo = normalize_github_repo(anchor.get("href"))
                if repo:
                    return DetailResult(url, repo)
        return DetailResult(url, None)
    except Exception as exc:
        return DetailResult(url, None, str(exc))


def collect_mcp_so_urls(work_dir: Path, workers: int, retries: int, timeout: float, passes: int) -> tuple[set[str], int, int | None]:
    list_file = work_dir / "mcp_so_server_urls.txt"
    server_urls = set(list_file.read_text(encoding="utf-8").splitlines()) if list_file.exists() else set()
    first, total_pages, total_entries = mcp_so_list_page(1, retries, timeout)
    server_urls.update(first)
    for pass_number in range(1, passes + 1):
        before = len(server_urls)
        print(f"[MCP.so] Listing pass {pass_number}/{passes}: {total_pages} pages", flush=True)
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(mcp_so_list_page, page, retries, timeout): page for page in range(2, total_pages + 1)}
            for index, future in enumerate(concurrent.futures.as_completed(futures), 1):
                page_urls, _, page_total = future.result()
                server_urls.update(page_urls)
                total_entries = page_total or total_entries
                if index % 50 == 0 or index == len(futures):
                    print(f"[MCP.so] List pages {index + 1}/{total_pages}; unique detail URLs {len(server_urls)}", flush=True)
        list_file.write_text("".join(f"{url}\n" for url in sorted(server_urls)), encoding="utf-8")
        print(f"[MCP.so] Pass {pass_number} added {len(server_urls) - before} URLs", flush=True)
    return server_urls, total_pages, total_entries


def crawl_mcp_so(
    work_dir: Path, workers: int, retries: int, timeout: float, passes: int
) -> tuple[set[str], dict[str, object]]:
    server_urls, total_pages, total_entries = collect_mcp_so_urls(work_dir, workers, retries, timeout, passes)
    checkpoint = work_dir / "mcp_so_details.jsonl"
    completed = read_jsonl(checkpoint, "source_url")
    pending = sorted(server_urls - completed.keys())
    print(f"[MCP.so] Detail pages total={len(server_urls)}, resumed={len(completed)}, pending={len(pending)}", flush=True)
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(mcp_so_detail, url, retries, timeout) for url in pending]
        buffer: list[dict[str, object]] = []
        for index, future in enumerate(concurrent.futures.as_completed(futures), 1):
            result = future.result()
            item = {"source_url": result.source_url, "repository_url": result.repository_url, "error": result.error}
            completed[result.source_url] = item
            buffer.append(item)
            if len(buffer) >= 50:
                append_jsonl(checkpoint, buffer)
                buffer.clear()
            if index % 250 == 0 or index == len(futures):
                print(f"[MCP.so] Details {index}/{len(futures)}", flush=True)
        if buffer:
            append_jsonl(checkpoint, buffer)
    repos = {str(item["repository_url"]) for item in completed.values() if item.get("repository_url")}
    failures = sum(bool(item.get("error")) for item in completed.values())
    return repos, {
        "source": f"{MCP_SO}/servers",
        "declared_server_entries": total_entries,
        "pages": total_pages,
        "unique_detail_urls": len(server_urls),
        "details_processed": len(completed),
        "unique_github_repositories": len(repos),
        "without_github_repository": sum(not item.get("repository_url") and not item.get("error") for item in completed.values()),
        "request_failures": failures,
    }


def parse_pulse_list(document: str) -> tuple[set[str], int | None, int | None]:
    soup = BeautifulSoup(document, "html.parser")
    urls: set[str] = set()
    for anchor in soup.select('a[href^="/servers/"]'):
        parsed = urlparse(anchor.get("href", ""))
        if re.fullmatch(r"/servers/[^/]+", parsed.path.rstrip("/")):
            urls.add(f"{PULSE}{parsed.path.rstrip('/')}")
    text = soup.get_text(" ", strip=True)
    total_match = re.search(r"Showing\s+[\d,]+\s*-\s*[\d,]+\s+of\s+([\d,]+)\s+servers", text, re.I)
    total = int(total_match.group(1).replace(",", "")) if total_match else None
    pages = []
    for anchor in soup.select('a[href*="page="]'):
        for value in parse_qs(urlparse(anchor.get("href", "")).query).get("page", []):
            if value.isdigit():
                pages.append(int(value))
    total_pages = max(pages) if pages else (math.ceil(total / 42) if total else None)
    return urls, total_pages, total


def parse_pulse_detail(document: str, source_url: str) -> DetailResult:
    soup = BeautifulSoup(document, "html.parser")
    candidates: list[tuple[int, str]] = []
    for anchor in soup.select('a[href*="github.com"]'):
        repo = normalize_github_repo(anchor.get("href"))
        if not repo:
            continue
        label = anchor.get_text(" ", strip=True).casefold()
        score = 0
        if "github repo" in label or label == "repository":
            score += 100
        if "source" in label:
            score += 40
        if "server.json" in label:
            score -= 30
        if "maintain" in label or "user/organization" in label:
            score -= 20
        candidates.append((score, repo))
    if not candidates:
        return DetailResult(source_url, None)
    candidates.sort(key=lambda item: (-item[0], item[1].casefold()))
    return DetailResult(source_url, candidates[0][1])


async def playwright_get_text(request_context, url: str, retries: int, timeout_seconds: float) -> str:
    last_error: Exception | None = None
    for attempt in range(retries + 1):
        try:
            response = await request_context.get(url, timeout=timeout_seconds * 1000)
            if response.ok:
                return await response.text()
            last_error = RuntimeError(f"HTTP {response.status}")
        except Exception as exc:
            last_error = exc
        if attempt < retries:
            await asyncio.sleep(min(2**attempt, 12))
    raise RuntimeError(f"GET {url} failed after {retries + 1} attempts: {last_error}")


async def crawl_pulse_async(
    work_dir: Path,
    workers: int,
    retries: int,
    timeout: float,
    passes: int,
    headed: bool,
) -> tuple[set[str], dict[str, object]]:
    try:
        from playwright.async_api import async_playwright
    except ImportError as exc:
        raise RuntimeError("PulseMCP requires Playwright. Run: pip install playwright && playwright install chromium") from exc

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch(headless=not headed)
        context = await browser.new_context(user_agent=USER_AGENT, locale="en-US")
        page = await context.new_page()
        try:
            await page.goto(f"{PULSE}/servers", wait_until="domcontentloaded", timeout=timeout * 1000)
            document = await page.content()
            first_urls, total_pages, total_entries = parse_pulse_list(document)
            if not first_urls or not total_pages:
                if not headed:
                    raise RuntimeError(
                        "PulseMCP blocked the headless browser. Re-run with --pulse-headed and complete any browser check."
                    )
                print("PulseMCP has not loaded. Complete any Cloudflare check in the browser, then press Enter.", flush=True)
                await asyncio.to_thread(input)
                document = await page.content()
                first_urls, total_pages, total_entries = parse_pulse_list(document)
            if not first_urls or not total_pages:
                raise RuntimeError("Could not read PulseMCP directory after browser verification")

            list_file = work_dir / "pulsemcp_server_urls.txt"
            server_urls = set(list_file.read_text(encoding="utf-8").splitlines()) if list_file.exists() else set()
            server_urls.update(first_urls)
            semaphore = asyncio.Semaphore(max(1, min(workers, 12)))
            page_pool: asyncio.Queue = asyncio.Queue()
            await page_pool.put(page)
            for _ in range(max(0, min(workers, 6) - 1)):
                await page_pool.put(await context.new_page())

            async def get_pulse_text(url: str) -> str:
                """Use the shared-cookie request client, then fall back to real pages."""
                async with semaphore:
                    try:
                        response = await context.request.get(url, timeout=timeout * 1000)
                        if response.ok:
                            text = await response.text()
                            if "Attention Required!" not in text and "Sorry, you have been blocked" not in text:
                                return text
                    except Exception:
                        pass

                    browser_page = await page_pool.get()
                    try:
                        last_error: Exception | None = None
                        for attempt in range(retries + 1):
                            try:
                                await browser_page.goto(url, wait_until="domcontentloaded", timeout=timeout * 1000)
                                text = await browser_page.content()
                                if "Attention Required!" in text or "Sorry, you have been blocked" in text:
                                    raise RuntimeError("Cloudflare blocked the browser page")
                                return text
                            except Exception as exc:
                                last_error = exc
                                if attempt < retries:
                                    await asyncio.sleep(min(2**attempt, 12))
                        raise RuntimeError(f"Browser GET {url} failed: {last_error}")
                    finally:
                        await page_pool.put(browser_page)

            async def read_list(page_number: int) -> tuple[set[str], int | None]:
                text = await get_pulse_text(f"{PULSE}/servers?page={page_number}")
                urls, _, total = parse_pulse_list(text)
                if not urls:
                    raise RuntimeError(f"PulseMCP list page {page_number} returned no server links")
                return urls, total

            for pass_number in range(1, passes + 1):
                before = len(server_urls)
                print(f"[PulseMCP] Listing pass {pass_number}/{passes}: {total_pages} pages", flush=True)
                tasks = [asyncio.create_task(read_list(number)) for number in range(2, total_pages + 1)]
                for index, task in enumerate(asyncio.as_completed(tasks), 1):
                    urls, current_total = await task
                    server_urls.update(urls)
                    total_entries = current_total or total_entries
                    if index % 50 == 0 or index == len(tasks):
                        print(f"[PulseMCP] List pages {index + 1}/{total_pages}; unique detail URLs {len(server_urls)}", flush=True)
                list_file.write_text("".join(f"{url}\n" for url in sorted(server_urls)), encoding="utf-8")
                print(f"[PulseMCP] Pass {pass_number} added {len(server_urls) - before} URLs", flush=True)

            checkpoint = work_dir / "pulsemcp_details.jsonl"
            completed = read_jsonl(checkpoint, "source_url")
            pending = sorted(server_urls - completed.keys())
            print(f"[PulseMCP] Detail pages total={len(server_urls)}, resumed={len(completed)}, pending={len(pending)}", flush=True)

            async def read_detail(url: str) -> DetailResult:
                try:
                    text = await get_pulse_text(url)
                    return parse_pulse_detail(text, url)
                except Exception as exc:
                    return DetailResult(url, None, str(exc))

            tasks = [asyncio.create_task(read_detail(url)) for url in pending]
            buffer: list[dict[str, object]] = []
            for index, task in enumerate(asyncio.as_completed(tasks), 1):
                result = await task
                item = {"source_url": result.source_url, "repository_url": result.repository_url, "error": result.error}
                completed[result.source_url] = item
                buffer.append(item)
                if len(buffer) >= 50:
                    append_jsonl(checkpoint, buffer)
                    buffer.clear()
                if index % 250 == 0 or index == len(tasks):
                    print(f"[PulseMCP] Details {index}/{len(tasks)}", flush=True)
            if buffer:
                append_jsonl(checkpoint, buffer)

            repos = {str(item["repository_url"]) for item in completed.values() if item.get("repository_url")}
            failures = sum(bool(item.get("error")) for item in completed.values())
            summary = {
                "source": f"{PULSE}/servers",
                "declared_server_entries": total_entries,
                "pages": total_pages,
                "unique_detail_urls": len(server_urls),
                "details_processed": len(completed),
                "unique_github_repositories": len(repos),
                "without_github_repository": sum(not item.get("repository_url") and not item.get("error") for item in completed.values()),
                "request_failures": failures,
            }
            return repos, summary
        finally:
            await context.close()
            await browser.close()


def write_clone_file(path: Path, repos: set[str]) -> None:
    path.write_text("".join(f"{clone_command(repo)}\n" for repo in sorted(repos, key=str.casefold)), encoding="utf-8")


def write_outputs(output_dir: Path, source_repos: dict[str, set[str]], summaries: dict[str, dict[str, object]]) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    file_names = {
        "github-mcp": "github-mcp-clone.txt",
        "mcp-so": "mcp-so-clone.txt",
        "pulsemcp": "pulsemcp-clone.txt",
    }
    for source, repos in source_repos.items():
        write_clone_file(output_dir / file_names[source], repos)

    repo_sources: dict[str, set[str]] = defaultdict(set)
    for source, repos in source_repos.items():
        for repo in repos:
            repo_sources[repo].add(source)
    all_repos = set(repo_sources)
    write_clone_file(output_dir / "all-mcp-clone-deduplicated.txt", all_repos)

    with (output_dir / "repository-index.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["repository_url", "directory_name", "sources", "clone_command"])
        for repo in sorted(all_repos, key=str.casefold):
            writer.writerow([repo, destination_name(repo), ";".join(sorted(repo_sources[repo])), clone_command(repo)])

    ps_lines = [
        "$ErrorActionPreference = 'Continue'",
        "$root = Join-Path $PSScriptRoot 'repositories'",
        "New-Item -ItemType Directory -Force -Path $root | Out-Null",
        "$failed = New-Object System.Collections.Generic.List[string]",
    ]
    sh_lines = [
        "#!/usr/bin/env bash",
        "set -u",
        'root="$(cd "$(dirname "$0")" && pwd)/repositories"',
        'mkdir -p "$root"',
        "failed=0",
    ]
    for repo in sorted(all_repos, key=str.casefold):
        dest = destination_name(repo)
        ps_lines.extend([
            f"$dest = Join-Path $root '{dest.replace("'", "''")}'",
            f"if (Test-Path -LiteralPath $dest) {{ Write-Host 'SKIP {dest}' }} else {{ git clone '{repo}' $dest; if ($LASTEXITCODE -ne 0) {{ $failed.Add('{repo}') }} }}",
        ])
        sh_lines.append(
            f"if [[ -e \"$root/{dest}\" ]]; then echo {shlex.quote('SKIP ' + dest)}; "
            f"else git clone {shlex.quote(repo)} \"$root/{dest}\" || failed=$((failed+1)); fi"
        )
    ps_lines.extend([
        "if ($failed.Count -gt 0) {",
        "  $failed | Set-Content -LiteralPath (Join-Path $PSScriptRoot 'clone-failures.txt') -Encoding utf8",
        "  Write-Host \"FAILED: $($failed.Count) repositories. See clone-failures.txt\"",
        "}",
    ])
    sh_lines.extend([
        'echo "Failed repositories: $failed"',
        "exit $((failed > 0))",
    ])
    (output_dir / "clone_all.ps1").write_text("\n".join(ps_lines) + "\n", encoding="utf-8-sig")
    (output_dir / "clone_all.sh").write_text("\n".join(sh_lines) + "\n", encoding="utf-8", newline="\n")

    report = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "sources": summaries,
        "source_unique_repository_counts": {source: len(repos) for source, repos in source_repos.items()},
        "all_sources_unique_github_repositories": len(all_repos),
    }
    (output_dir / "summary.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def parse_sources(value: str) -> list[str]:
    aliases = {"github": "github-mcp", "github-mcp": "github-mcp", "mcpso": "mcp-so", "mcp-so": "mcp-so", "pulse": "pulsemcp", "pulsemcp": "pulsemcp"}
    result: list[str] = []
    for item in value.split(","):
        key = item.strip().casefold()
        if key not in aliases:
            raise argparse.ArgumentTypeError(f"Unknown source: {item}")
        if aliases[key] not in result:
            result.append(aliases[key])
    return result


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Collect MCP GitHub repositories and build developer_project clone commands")
    parser.add_argument("--output-dir", type=Path, default=Path("mcp-crawl-output"))
    parser.add_argument("--work-dir", type=Path, default=Path("mcp-crawl-state"))
    parser.add_argument("--sources", type=parse_sources, default=parse_sources("github,mcpso,pulse"), help="Comma-separated: github,mcpso,pulse")
    parser.add_argument("--workers", type=int, default=20, help="Concurrent requests (default: 20)")
    parser.add_argument("--retries", type=int, default=4)
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--listing-passes", type=int, default=2, help="Repeat paginated listings to reduce misses from live reordering")
    parser.add_argument("--pulse-headed", action="store_true", help="Show Chromium for PulseMCP/Cloudflare verification")
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_console()
    args = build_parser().parse_args(argv)
    if args.workers < 1 or args.retries < 0 or args.timeout <= 0 or args.listing_passes < 1:
        raise SystemExit("workers/timeout/listing-passes must be positive; retries cannot be negative")
    args.work_dir.mkdir(parents=True, exist_ok=True)
    source_repos: dict[str, set[str]] = {}
    summaries: dict[str, dict[str, object]] = {}

    if "github-mcp" in args.sources:
        source_repos["github-mcp"], summaries["github-mcp"] = crawl_github_registry(
            args.work_dir, args.workers, args.retries, args.timeout
        )
    if "mcp-so" in args.sources:
        source_repos["mcp-so"], summaries["mcp-so"] = crawl_mcp_so(
            args.work_dir, args.workers, args.retries, args.timeout, args.listing_passes
        )
    if "pulsemcp" in args.sources:
        source_repos["pulsemcp"], summaries["pulsemcp"] = asyncio.run(
            crawl_pulse_async(
                args.work_dir,
                args.workers,
                args.retries,
                args.timeout,
                args.listing_passes,
                args.pulse_headed,
            )
        )

    write_outputs(args.output_dir, source_repos, summaries)
    print(f"Done. Outputs: {args.output_dir.resolve()}", flush=True)
    for source, repos in source_repos.items():
        print(f"  {source}: {len(repos)} unique GitHub repositories", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
