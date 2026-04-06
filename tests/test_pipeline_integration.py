import asyncio

import httpx
import pytest

from src.stream.pipeline import create_pipeline
from tests.conftest import make_item

FAKE_SEARCH_RESPONSE = {
    "items": [
        {
            "repository": {
                "full_name": "owner/repo-a",
                "html_url": "https://github.com/owner/repo-a",
            },
            "path": "src/main.py",
            "sha": "aaa111",
        },
        {
            "repository": {
                "full_name": "owner/repo-b",
                "html_url": "https://github.com/owner/repo-b",
            },
            "path": "lib/utils.py",
            "sha": "bbb222",
        },
    ]
}

FAKE_LANGUAGES = {
    "owner/repo-a": ["Python", "Rust"],
    "owner/repo-b": ["Go"],
}


@pytest.fixture
def patch_github(monkeypatch):
    async def fake_search_code(query, per_page=30, page=1):
        return FAKE_SEARCH_RESPONSE

    async def fake_fetch_languages(repo_full_name):
        return FAKE_LANGUAGES.get(repo_full_name, [])

    monkeypatch.setattr("src.stream.pipeline.search_code", fake_search_code)
    monkeypatch.setattr(
        "src.stream.pipeline.fetch_repo_languages", fake_fetch_languages
    )


@pytest.mark.asyncio
async def test_pipeline_emits_items(repo, patch_github):
    pipeline, trigger = create_pipeline(repo=repo)
    results = []

    pipeline.subscribe(on_next=lambda item: results.append(item))
    trigger.on_next("langchain")

    await asyncio.sleep(0.1)

    assert len(results) == 2


@pytest.mark.asyncio
async def test_pipeline_parses_items(repo, patch_github):
    pipeline, trigger = create_pipeline(repo=repo)
    results = []

    pipeline.subscribe(on_next=lambda item: results.append(item))
    trigger.on_next("langchain")

    await asyncio.sleep(0.1)

    names = {r.repo_name for r in results}
    assert "owner/repo-a" in names
    assert "owner/repo-b" in names


@pytest.mark.asyncio
async def test_pipeline_enriches_languages(repo, patch_github):
    pipeline, trigger = create_pipeline(repo=repo)
    results = []

    pipeline.subscribe(on_next=lambda item: results.append(item))
    trigger.on_next("langchain")

    await asyncio.sleep(0.1)

    by_name = {r.repo_name: r for r in results}
    assert by_name["owner/repo-a"].repo_languages == ["Python", "Rust"]
    assert by_name["owner/repo-b"].repo_languages == ["Go"]


@pytest.mark.asyncio
async def test_pipeline_persists_to_db(repo, patch_github):
    pipeline, trigger = create_pipeline(repo=repo)
    results = []

    pipeline.subscribe(on_next=lambda item: results.append(item))
    trigger.on_next("langchain")

    await asyncio.sleep(0.1)

    assert await repo.is_already_tracked(results[0].dedup_key) is True
    assert await repo.is_already_tracked(results[1].dedup_key) is True


@pytest.mark.asyncio
async def test_pipeline_marks_new_projects(repo, patch_github):
    pipeline, trigger = create_pipeline(repo=repo)
    results = []

    pipeline.subscribe(on_next=lambda item: results.append(item))
    trigger.on_next("langchain")

    await asyncio.sleep(0.1)

    new_projects = [r for r in results if r.is_new_project]
    assert len(new_projects) >= 1


@pytest.mark.asyncio
async def test_pipeline_deduplicates(repo, patch_github):
    pipeline, trigger = create_pipeline(repo=repo)
    results = []

    pipeline.subscribe(on_next=lambda item: results.append(item))
    trigger.on_next("langchain")
    await asyncio.sleep(0.1)

    first_count = len(results)

    trigger.on_next("langchain")
    await asyncio.sleep(0.1)

    assert len(results) == first_count


@pytest.mark.asyncio
async def test_pipeline_sets_keyword(repo, patch_github):
    pipeline, trigger = create_pipeline(repo=repo)
    results = []

    pipeline.subscribe(on_next=lambda item: results.append(item))
    trigger.on_next("langchain")

    await asyncio.sleep(0.1)

    assert all(r.keyword == "langchain" for r in results)


@pytest.mark.asyncio
async def test_pipeline_survives_error(repo, monkeypatch):
    call_count = 0

    async def failing_then_ok(query, per_page=30, page=1):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise Exception("GitHub is down")
        return FAKE_SEARCH_RESPONSE

    async def fake_fetch_languages(repo_full_name):
        return FAKE_LANGUAGES.get(repo_full_name, [])

    monkeypatch.setattr("src.stream.pipeline.search_code", failing_then_ok)
    monkeypatch.setattr(
        "src.stream.pipeline.fetch_repo_languages", fake_fetch_languages
    )

    pipeline, trigger = create_pipeline(repo=repo)
    results = []
    errors = []

    pipeline.subscribe(
        on_next=lambda item: results.append(item),
        on_error=lambda e: errors.append(e),
    )

    trigger.on_next("langchain")
    await asyncio.sleep(0.1)

    trigger.on_next("langchain")
    await asyncio.sleep(0.1)

    assert len(errors) == 0
    assert len(results) == 2


@pytest.mark.asyncio
async def test_pipeline_retries_on_rate_limit_then_gives_up(repo, monkeypatch):
    async def fake_search_code(query, per_page=30, page=1):
        return FAKE_SEARCH_RESPONSE

    call_count = 0

    async def rate_limited_languages(repo_full_name):
        nonlocal call_count
        call_count += 1
        response = httpx.Response(
            status_code=429,
            request=httpx.Request(
                "GET", f"https://api.github.com/repos/{repo_full_name}/languages"
            ),
        )
        raise httpx.HTTPStatusError(
            "rate limited", request=response.request, response=response
        )

    monkeypatch.setattr("src.stream.pipeline.search_code", fake_search_code)
    monkeypatch.setattr(
        "src.stream.pipeline.fetch_repo_languages", rate_limited_languages
    )

    pipeline, trigger = create_pipeline(repo=repo)
    results = []

    pipeline.subscribe(on_next=lambda item: results.append(item))
    trigger.on_next("langchain")

    await asyncio.sleep(0.3)

    assert len(results) == 2
    assert all(r.repo_languages == [] for r in results)
    assert call_count > 2  # retried


@pytest.mark.asyncio
async def test_pipeline_returns_empty_languages_on_non_rate_limit_error(
    repo, monkeypatch
):
    async def fake_search_code(query, per_page=30, page=1):
        return FAKE_SEARCH_RESPONSE

    async def broken_languages(repo_full_name):
        raise ConnectionError("network down")

    monkeypatch.setattr("src.stream.pipeline.search_code", fake_search_code)
    monkeypatch.setattr("src.stream.pipeline.fetch_repo_languages", broken_languages)

    pipeline, trigger = create_pipeline(repo=repo)
    results = []

    pipeline.subscribe(on_next=lambda item: results.append(item))
    trigger.on_next("langchain")

    await asyncio.sleep(0.1)

    assert len(results) == 2
    assert all(r.repo_languages == [] for r in results)
