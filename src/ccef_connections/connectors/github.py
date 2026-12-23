"""
GitHub connector for CCEF connections library.

Commits files to a GitHub repository over the REST API, for jobs that sync data
to a JSON file and publish it with GitHub Pages.

Uses a Personal Access Token from the {NAME}_PASSWORD env var. Make it a
fine-grained PAT scoped to a single repo with Contents: Read & Write, so a leaked
token can do the least damage.
"""

import base64
import logging
from typing import Any, Dict, Optional

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_github_operation
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
    WriteError,
)

logger = logging.getLogger(__name__)

GITHUB_API_BASE = "https://api.github.com"


class GitHubConnector(BaseConnection):
    """
    GitHub connector for committing files to a repository.

    Most jobs need only `put_file_if_changed`, which commits a file only when its
    contents differ and so is safe to run on every tick.

    The PAT is read from {credential_name}_PASSWORD. The default name is
    GITHUB_PAT, but a separate PAT per repo is strongly recommended:

        # The env var is DYNAMIC_ACTION_MAP_GITHUB_PAT_PASSWORD.
        >>> with GitHubConnector(credential_name="DYNAMIC_ACTION_MAP_GITHUB_PAT") as gh:
        ...     gh.put_file_if_changed(
        ...         repo="myorg/myrepo",
        ...         path="data/states.json",
        ...         content_bytes=b"...",
        ...         message="Daily sync",
        ...     )
    """

    def __init__(self, credential_name: str = "GITHUB_PAT") -> None:
        """
        Initialize the GitHub connector.

        Args:
            credential_name: Credential to read the PAT from. The env var is
                {credential_name}_PASSWORD. Default: GITHUB_PAT.
        """
        super().__init__()
        self._credential_name = credential_name
        self._token: Optional[str] = None

    def connect(self) -> None:
        """
        Load the PAT into memory.

        Raises:
            CredentialError: If the PAT is missing
            ConnectionError: If credential lookup fails for any other reason
        """
        try:
            self._token = self._credential_manager.get_github_pat(self._credential_name)
            self._is_connected = True
            logger.info(
                f"Successfully connected to GitHub (credential: {self._credential_name})"
            )
        except CredentialError:
            logger.error(
                f"Failed to connect to GitHub: credential {self._credential_name} missing"
            )
            raise
        except Exception as e:
            logger.error(f"Failed to connect to GitHub: {e}")
            raise ConnectionError(f"Failed to connect to GitHub: {e}") from e

    def disconnect(self) -> None:
        """Clear the PAT from memory."""
        self._token = None
        self._is_connected = False
        logger.debug("Disconnected from GitHub")

    def health_check(self) -> bool:
        """
        Check the connection by calling GET /user.

        Returns:
            True if the PAT is valid and the API is reachable, False otherwise
        """
        if not self._is_connected or not self._token:
            return False
        try:
            self._request("GET", "/user")
            return True
        except Exception:
            return False

    # -- HTTP helpers --------------------------------------------------

    def _get_headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {self._token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Optional[Any]:
        """
        Send one API request, with auth headers and standard error mapping.

        Returns parsed JSON, or None for 204/404.

        Raises:
            AuthenticationError: For 401, or 403 not caused by rate limiting
            RateLimitError: For 429 or 403 with x-ratelimit-remaining: 0
            ConnectionError: For other 4xx/5xx or network failures
        """
        if not self._is_connected and not self._token:
            self.connect()

        url = f"{GITHUB_API_BASE}{path}"

        try:
            resp = requests.request(
                method,
                url,
                headers=self._get_headers(),
                params=params,
                json=json_body,
                timeout=30,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"GitHub API request failed: {e}") from e

        # GitHub uses 403 for rate limits as well as scope failures; a remaining
        # quota of 0 marks the rate limit.
        if resp.status_code == 429 or (
            resp.status_code == 403
            and resp.headers.get("x-ratelimit-remaining") == "0"
        ):
            retry_after = _parse_retry_after(resp.headers)
            raise RateLimitError(
                f"GitHub rate limit exceeded, retry after {retry_after}s",
                retry_after=retry_after,
            )

        if resp.status_code == 401:
            raise AuthenticationError(
                f"GitHub authentication failed: {resp.text}"
            )

        if resp.status_code == 403:
            raise AuthenticationError(
                f"GitHub authorization failed (token lacks required scope?): {resp.text}"
            )

        if resp.status_code == 404:
            return None

        if resp.status_code == 204:
            return None

        if resp.status_code >= 400:
            raise ConnectionError(
                f"GitHub API error {resp.status_code}: {resp.text}"
            )

        return resp.json()

    # -- Contents API --------------------------------------------------

    @retry_github_operation
    def get_file(
        self, repo: str, path: str, ref: str = "main"
    ) -> Optional[Dict[str, Any]]:
        """
        Fetch a file from a repository.

        Args:
            repo: Repository in 'owner/name' form, e.g.
                'common-cause/dynamic-action-map'.
            path: Path to the file from the repo root (no leading slash).
            ref: Branch, tag, or commit SHA. Default 'main'.

        Returns:
            Dict with 'content_bytes' (bytes) and 'sha' (str) for the file, or
            None on any 404: the file, `ref` or repo was not found.

        Raises:
            WriteError: If `path` is a directory rather than a file
            AuthenticationError: If GitHub refuses the PAT
            ConnectionError: For other API failures
        """
        result = self._request(
            "GET", f"/repos/{repo}/contents/{path}", params={"ref": ref}
        )
        if result is None:
            return None
        if isinstance(result, list):
            raise WriteError(
                f"Path '{path}' in {repo} is a directory, not a file"
            )
        try:
            content_bytes = base64.b64decode(result["content"])
        except (KeyError, ValueError) as e:
            raise ConnectionError(
                f"GitHub response missing or invalid 'content' field: {e}"
            ) from e
        return {"content_bytes": content_bytes, "sha": result["sha"]}

    @retry_github_operation
    def put_file(
        self,
        repo: str,
        path: str,
        content_bytes: bytes,
        message: str,
        branch: str = "main",
        sha: Optional[str] = None,
    ) -> str:
        """
        Create or update a file in a repository.

        `put_file_if_changed` looks up the SHA for you and is preferred for sync
        jobs.

        Args:
            repo: Repository in 'owner/name' form.
            path: Path to the file from the repo root.
            content_bytes: File contents as bytes.
            message: Commit message.
            branch: Branch to commit to. Default 'main'.
            sha: The file's current SHA on `branch`. Required for updates; omit
                for new files.

        Returns:
            The new commit SHA.

        Raises:
            WriteError: If the API rejects the write (e.g. SHA mismatch,
                branch protection) or answers 404
            AuthenticationError: If the PAT lacks write access
            ConnectionError: For other API failures
        """
        body: Dict[str, Any] = {
            "message": message,
            "content": base64.b64encode(content_bytes).decode("ascii"),
            "branch": branch,
        }
        if sha is not None:
            body["sha"] = sha

        try:
            result = self._request(
                "PUT", f"/repos/{repo}/contents/{path}", json_body=body
            )
        except ConnectionError as e:
            # Surface 409 (SHA conflict) and 422 (validation) as WriteError.
            msg = str(e)
            if "409" in msg or "422" in msg:
                raise WriteError(
                    f"Write to {repo}:{path} rejected: {e}"
                ) from e
            raise

        if not result or "commit" not in result:
            raise WriteError(
                f"Unexpected response writing {repo}:{path}: {result}"
            )
        commit_sha: str = result["commit"]["sha"]
        logger.info(f"Wrote {repo}:{path} on {branch} ({commit_sha[:7]})")
        return commit_sha

    def put_file_if_changed(
        self,
        repo: str,
        path: str,
        content_bytes: bytes,
        message: str,
        branch: str = "main",
    ) -> Optional[str]:
        """
        Create or update a file, but skip the commit if its contents are identical.

        Args:
            repo: Repository in 'owner/name' form.
            path: Path to the file from the repo root.
            content_bytes: New file contents as bytes.
            message: Commit message (used only if a write happens).
            branch: Branch to commit to. Default 'main'.

        Returns:
            The new commit SHA, or None if the file was already up to date.

        Raises:
            WriteError, AuthenticationError, ConnectionError: As for `put_file`.
        """
        existing = self.get_file(repo, path, ref=branch)
        if existing is not None and existing["content_bytes"] == content_bytes:
            logger.info(f"{repo}:{path} on {branch} unchanged — skipping write")
            return None
        sha = existing["sha"] if existing else None
        return self.put_file(
            repo, path, content_bytes, message, branch=branch, sha=sha
        )

    # -- Git data API --------------------------------------------------

    @retry_github_operation
    def replace_branch(
        self,
        repo: str,
        branch: str,
        files: Dict[str, bytes],
        message: str,
    ) -> str:
        """
        Make `branch` a single parentless commit holding exactly `files`.

        ⚠ This force-moves the branch. Files not in `files` and every earlier commit
        on the branch are gone afterwards, so never point it at a branch whose
        history matters. It is for a generated site (e.g. a GitHub Pages branch)
        where removed content must not stay in public history. `put_file` keeps
        history.

        Creates the branch if it doesn't exist. A fine-grained PAT with Contents:
        Read & Write on the repo is enough.

        Args:
            repo: Repository in 'owner/name' form.
            branch: Branch to replace, without 'refs/heads/'.
            files: {path from repo root: contents}. Must not be empty.
            message: Commit message for the single commit.

        Returns:
            The new commit SHA.

        Raises:
            WriteError: If `files` is empty or the API rejects a step
            AuthenticationError: If the PAT lacks write access
            ConnectionError: For other API failures
        """
        if not files:
            raise WriteError(f"Refusing to replace {repo}:{branch} with no files")

        tree = []
        for path in sorted(files):
            blob = self._request(
                "POST",
                f"/repos/{repo}/git/blobs",
                json_body={
                    "content": base64.b64encode(files[path]).decode("ascii"),
                    "encoding": "base64",
                },
            )
            if not blob or "sha" not in blob:
                raise WriteError(f"Blob upload failed for {repo}:{path}: {blob}")
            tree.append(
                {"path": path, "mode": "100644", "type": "blob", "sha": blob["sha"]}
            )

        new_tree = self._request(
            "POST", f"/repos/{repo}/git/trees", json_body={"tree": tree}
        )
        if not new_tree or "sha" not in new_tree:
            raise WriteError(f"Tree creation failed for {repo}: {new_tree}")

        commit = self._request(
            "POST",
            f"/repos/{repo}/git/commits",
            json_body={"message": message, "tree": new_tree["sha"], "parents": []},
        )
        if not commit or "sha" not in commit:
            raise WriteError(f"Commit creation failed for {repo}: {commit}")
        commit_sha: str = commit["sha"]

        existing = self._request("GET", f"/repos/{repo}/git/ref/heads/{branch}")
        try:
            if existing is None:
                self._request(
                    "POST",
                    f"/repos/{repo}/git/refs",
                    json_body={"ref": f"refs/heads/{branch}", "sha": commit_sha},
                )
            else:
                self._request(
                    "PATCH",
                    f"/repos/{repo}/git/refs/heads/{branch}",
                    json_body={"sha": commit_sha, "force": True},
                )
        except ConnectionError as e:
            msg = str(e)
            if "409" in msg or "422" in msg:
                raise WriteError(
                    f"Moving {repo}:{branch} to {commit_sha[:7]} rejected: {e}"
                ) from e
            raise

        logger.info(
            f"Replaced {repo}:{branch} with {len(files)} file(s) ({commit_sha[:7]})"
        )
        return commit_sha


def _parse_retry_after(headers: Dict[str, str]) -> int:
    """
    Return how many seconds a GitHub rate-limit response asks us to wait.

    Uses the Retry-After header (seconds), then x-ratelimit-reset (a Unix
    timestamp), then 60s.
    """
    retry_after = headers.get("Retry-After")
    if retry_after:
        try:
            return int(retry_after)
        except ValueError:
            pass

    reset = headers.get("x-ratelimit-reset")
    if reset:
        try:
            import time

            delta = int(reset) - int(time.time())
            return max(delta, 1)
        except ValueError:
            pass

    return 60
