import asyncio
import logging

import httpx

from src.config import get_github_token

logger = logging.getLogger(__name__)

GITHUB_API_BASE = "https://api.github.com"
GITHUB_API_VERSION = "2022-11-28"


def create_auth_headers() -> dict[str, str] | None:
    token = get_github_token()
    return {"Authorization": f"token {token}"}


def create_headers() -> dict[str, str]:
    headers = {
        "X-GitHub-Api-Version": GITHUB_API_VERSION,
    }
    auth = create_auth_headers()
    if auth:
        headers.update(auth)
    return headers


async def fetch_repo_languages(repo_full_name: str) -> list[str]:
    async with httpx.AsyncClient() as client:
        response = await client.get(
            f"{GITHUB_API_BASE}/repos/{repo_full_name}/languages",
            headers=create_headers(),
        )
        response.raise_for_status()
        return list(response.json().keys())


async def search_code(query: str, per_page: int = 30, page: int = 1) -> dict:
    async with httpx.AsyncClient() as client:
        response = await client.get(
            f"{GITHUB_API_BASE}/search/code",
            params={"q": query, "per_page": per_page, "page": page},
            headers=create_headers(),
        )
        if response.status_code in (429, 403):
            logger.info(f"Rate limited on search for '{query}'.")
            return {}
        if response.is_error:
            logger.error(
                f"Search failed for '{query}': {response.status_code} {response.text}"
            )
            return {}
        return response.json()
