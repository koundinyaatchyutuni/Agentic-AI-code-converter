"""Fetch Hive SQL files from a GitHub repository through the GitHub MCP server.

The converter connects to GitHub's hosted MCP server over Streamable HTTP,
using the read-only ``repos`` toolset, and calls its ``get_file_contents``
tool to walk a repository folder and download every file that matches the
input pattern. Downloaded files are saved under
``src/original_code/github/<owner>__<repo>/`` so the normal conversion
pipeline can process them like local files.

Authentication: put a GitHub personal access token in ``.env`` as
``GITHUB_PERSONAL_ACCESS_TOKEN`` (read access to repository contents is enough).
"""

from __future__ import annotations

import asyncio
import base64
import fnmatch
import json
import os
import re
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import AsyncIterator, Callable

from dotenv import load_dotenv
from mcp import Client
from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client
from mcp.types import (
    BlobResourceContents,
    CallToolResult,
    EmbeddedResource,
    ResourceLink,
    TextContent,
    TextResourceContents,
)

from utils.logger import get_logger

load_dotenv()
logger = get_logger(__name__)

# Repos toolset only, read-only: the converter can never write to GitHub.
DEFAULT_MCP_URL = "https://api.githubcopilot.com/mcp/x/repos/readonly"
TOKEN_ENV_VARS = ("GITHUB_PERSONAL_ACCESS_TOKEN", "GITHUB_TOKEN")
FILE_TOOL = "get_file_contents"
DEFAULT_MAX_FILES = 200
MAX_CONCURRENT_DOWNLOADS = 8
READ_TIMEOUT_SECONDS = 60

_SHA_RE = re.compile(r"^[0-9a-f]{40}$", re.IGNORECASE)
_URL_RE = re.compile(
    r"^(?:https?://)?github\.com/(?P<owner>[\w.-]+)/(?P<repo>[\w.-]+?)(?:\.git)?"
    r"(?:/(?:tree|blob)/(?P<ref>[^/]+)(?:/(?P<path>.*))?)?/?$"
)
_DEFAULT_BRANCH_NOTE = re.compile(r"provided ref '([^']*)' does not exist", re.IGNORECASE)


class GitHubMCPError(RuntimeError):
    """Raised when the GitHub MCP server cannot be reached or returns an error."""


@dataclass(frozen=True)
class RepoSpec:
    """A location inside a GitHub repository."""

    owner: str
    repo: str
    ref: str | None = None   # branch, tag, refs/... or 40-char commit SHA
    path: str = ""           # folder or file inside the repo; "" = repo root

    @property
    def slug(self) -> str:
        return f"{self.owner}/{self.repo}"


def parse_repo_spec(value: str, ref: str | None = None, path: str | None = None) -> RepoSpec:
    """Parse ``owner/repo``, ``owner/repo@ref`` or a github.com URL.

    A URL like ``https://github.com/o/r/tree/main/sql/hive`` supplies the ref
    and path; explicit ``ref`` / ``path`` arguments override them.
    """
    value = value.strip()
    url_ref = url_path = None
    match = _URL_RE.match(value)
    if match:
        owner, repo = match["owner"], match["repo"]
        url_ref, url_path = match["ref"], match["path"]
    else:
        slug, _, at_ref = value.partition("@")
        parts = slug.strip("/").split("/")
        if len(parts) != 2 or not all(parts):
            raise ValueError(f"Expected OWNER/REPO, OWNER/REPO@REF or a github.com URL, got '{value}'")
        owner, repo = parts
        url_ref = at_ref or None
    return RepoSpec(
        owner=owner,
        repo=repo,
        ref=ref or url_ref,
        path=(path if path is not None else url_path or "").strip("/"),
    )


def _get_token() -> str:
    for name in TOKEN_ENV_VARS:
        token = os.getenv(name)
        if token:
            return token
    raise GitHubMCPError(
        "GitHub token not found. Add GITHUB_PERSONAL_ACCESS_TOKEN=<token> to .env "
        "(a token with read access to repository contents)."
    )


def _result_text(result: CallToolResult) -> str:
    return "\n".join(c.text for c in result.content if isinstance(c, TextContent))


def _as_directory(result: CallToolResult) -> list[dict] | None:
    """Return directory entries if the tool result describes a directory."""
    for block in result.content:
        if isinstance(block, TextContent):
            try:
                data = json.loads(block.text)
            except ValueError:
                continue
            if isinstance(data, list) and all(isinstance(e, dict) and "path" in e for e in data):
                return data
    return None


def _as_file_text(result: CallToolResult, path: str) -> str:
    """Extract file text from a get_file_contents result."""
    for block in result.content:
        if isinstance(block, EmbeddedResource):
            res = block.resource
            if isinstance(res, TextResourceContents):
                return res.text
            if isinstance(res, BlobResourceContents):
                raw = base64.b64decode(res.blob)
                try:
                    return raw.decode("utf-8")
                except UnicodeDecodeError as exc:
                    raise GitHubMCPError(f"{path} is a binary file, not SQL text") from exc
        if isinstance(block, ResourceLink):
            raise GitHubMCPError(
                f"{path} is too large for the MCP server to return inline (>1 MB); download it manually"
            )
    # Older server versions returned the GitHub REST payload as JSON text.
    for block in result.content:
        if isinstance(block, TextContent):
            try:
                data = json.loads(block.text)
            except ValueError:
                continue
            if isinstance(data, dict) and data.get("encoding") == "base64" and "content" in data:
                return base64.b64decode(data["content"]).decode("utf-8")
    raise GitHubMCPError(f"No file content returned for {path}: {_result_text(result)[:300]}")


class GitHubMCPSource:
    """Reads repository files through the GitHub MCP server."""

    def __init__(
        self,
        url: str | None = None,
        token: str | None = None,
        client_factory: Callable[[], Client] | None = None,
    ) -> None:
        """
        Args:
            url: MCP endpoint. Defaults to GITHUB_MCP_URL from the environment,
                then the hosted read-only repos endpoint.
            token: GitHub token. Defaults to GITHUB_PERSONAL_ACCESS_TOKEN / GITHUB_TOKEN.
            client_factory: Returns a ready-to-enter ``mcp.Client``; used by tests
                to connect to an in-process server instead of GitHub.
        """
        self.url = url or os.getenv("GITHUB_MCP_URL") or DEFAULT_MCP_URL
        self._client_factory = client_factory
        self._token = token if client_factory is None else None
        if client_factory is None and self._token is None:
            self._token = _get_token()

    @asynccontextmanager
    async def _connect(self) -> AsyncIterator[Client]:
        if self._client_factory is not None:
            async with self._client_factory() as client:
                yield client
            return

        http_client = create_mcp_http_client(headers={"Authorization": f"Bearer {self._token}"})
        async with http_client:
            transport = streamable_http_client(self.url, http_client=http_client)
            async with Client(transport, read_timeout_seconds=READ_TIMEOUT_SECONDS) as client:
                yield client

    async def _call(self, client: Client, spec: RepoSpec, path: str) -> CallToolResult:
        args: dict[str, str] = {"owner": spec.owner, "repo": spec.repo, "path": path or "/"}
        if spec.ref and _SHA_RE.match(spec.ref):
            args["sha"] = spec.ref
        elif spec.ref:
            args["ref"] = spec.ref
        result = await client.call_tool(FILE_TOOL, args)
        if result.is_error:
            raise GitHubMCPError(f"{FILE_TOOL} failed for {spec.slug}/{path}: {_result_text(result)[:500]}")
        note = _DEFAULT_BRANCH_NOTE.search(_result_text(result))
        if note:
            raise GitHubMCPError(
                f"Ref '{note.group(1)}' does not exist in {spec.slug} "
                "(the server would silently fall back to the default branch)"
            )
        return result

    async def _collect_paths(
        self, client: Client, spec: RepoSpec, pattern: str, recursive: bool, max_files: int
    ) -> list[str]:
        """Walk the repo from ``spec.path`` and return file paths matching ``pattern``."""
        first = await self._call(client, spec, spec.path)
        entries = _as_directory(first)
        if entries is None:  # spec.path is a single file
            return [spec.path]

        matches: list[str] = []
        pending = [entries]
        while pending:
            for entry in pending.pop():
                kind, entry_path = entry.get("type"), entry["path"]
                if kind == "dir" and recursive:
                    sub = _as_directory(await self._call(client, spec, entry_path))
                    if sub is not None:
                        pending.append(sub)
                elif kind == "file" and fnmatch.fnmatch(entry.get("name", entry_path).lower(), pattern.lower()):
                    matches.append(entry_path)
                    if len(matches) >= max_files:
                        logger.warning("Reached max_files=%d; remaining files skipped", max_files)
                        return sorted(matches)
        return sorted(matches)

    async def fetch_files(
        self,
        spec: RepoSpec,
        pattern: str = "*.hql",
        recursive: bool = True,
        max_files: int = DEFAULT_MAX_FILES,
    ) -> dict[str, str]:
        """Return ``{repo_path: file_text}`` for every matching file under ``spec.path``."""
        logger.info(
            "Connecting to GitHub MCP server (%s) for %s ref=%s path=/%s",
            self.url, spec.slug, spec.ref or "<default>", spec.path,
        )
        try:
            async with self._connect() as client:
                tools = {t.name for t in (await client.list_tools()).tools}
                if FILE_TOOL not in tools:
                    raise GitHubMCPError(f"MCP server does not expose '{FILE_TOOL}' (tools: {sorted(tools)})")

                paths = await self._collect_paths(client, spec, pattern, recursive, max_files)
                logger.info("Found %d file(s) matching '%s' in %s", len(paths), pattern, spec.slug)

                semaphore = asyncio.Semaphore(MAX_CONCURRENT_DOWNLOADS)

                async def download(path: str) -> tuple[str, str | None]:
                    async with semaphore:
                        try:
                            text = _as_file_text(await self._call(client, spec, path), path)
                        except GitHubMCPError as exc:  # skip this file, keep the rest
                            logger.warning("Skipping %s: %s", path, exc)
                            return path, None
                        logger.debug("Downloaded %s (%d chars)", path, len(text))
                        return path, text

                results = await asyncio.gather(*(download(p) for p in paths))
                return {path: text for path, text in results if text is not None}
        except GitHubMCPError:
            raise
        except BaseException as exc:  # connection errors arrive wrapped in ExceptionGroups
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                raise
            leaf = exc
            while isinstance(leaf, BaseExceptionGroup) and leaf.exceptions:
                leaf = leaf.exceptions[0]
            if isinstance(leaf, GitHubMCPError):
                raise leaf from None
            hint = " Check that the token is valid and has repository read access." if "401" in str(leaf) or "403" in str(leaf) else ""
            raise GitHubMCPError(f"GitHub MCP request failed: {leaf}{hint}") from exc


def download_from_github(
    spec: RepoSpec,
    input_dir: Path,
    pattern: str = "*.hql",
    recursive: bool = True,
    max_files: int = DEFAULT_MAX_FILES,
    source: GitHubMCPSource | None = None,
) -> list[str]:
    """Download matching repo files into ``input_dir/github/<owner>__<repo>/``.

    Returns the saved file names relative to ``input_dir`` (POSIX style), ready
    to pass to the conversion batch.
    """
    source = source or GitHubMCPSource()
    files = asyncio.run(source.fetch_files(spec, pattern, recursive, max_files))

    dest_root = (input_dir / "github" / f"{spec.owner}__{spec.repo}").resolve()
    saved: list[str] = []
    for repo_path, text in files.items():
        relative = PurePosixPath(repo_path)
        if relative.is_absolute() or ".." in relative.parts:
            logger.warning("Skipping unsafe repository path '%s'", repo_path)
            continue
        target = dest_root.joinpath(*relative.parts)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
        saved.append(target.relative_to(input_dir.resolve()).as_posix())
        logger.info("Saved %s -> %s", repo_path, target)
    return saved
