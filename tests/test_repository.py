import pytest
from tests.conftest import make_item


@pytest.mark.asyncio
async def test_persist_new_repo_returns_true(repo):
    item = make_item()
    is_new = await repo.persist_search_result(item=item)
    assert is_new is True


@pytest.mark.asyncio
async def test_persist_existing_repo_returns_false(repo):
    item1 = make_item(file_path="a.py", sha="111")
    item2 = make_item(file_path="b.py", sha="222")

    await repo.persist_search_result(item=item1)
    is_new = await repo.persist_search_result(item=item2)

    assert is_new is False


@pytest.mark.asyncio
async def test_persist_duplicate_item_no_error(repo):
    item = make_item()
    await repo.persist_search_result(item=item)
    await repo.persist_search_result(item=item)


# --- is_already_tracked ---


@pytest.mark.asyncio
async def test_is_already_tracked_false_when_new(repo):
    item = make_item()
    assert await repo.is_already_tracked(item.dedup_key) is False


@pytest.mark.asyncio
async def test_is_already_tracked_true_after_persist(repo):
    item = make_item()
    await repo.persist_search_result(item=item)
    assert await repo.is_already_tracked(item.dedup_key) is True


# --- languages ---


@pytest.mark.asyncio
async def test_persist_saves_languages(repo):
    item = make_item(repo_languages=["Python", "Rust"])
    await repo.persist_search_result(item=item)

    result = await repo.get_language_frequency("langchain")

    languages = {r["language"] for r in result}
    assert "Python" in languages
    assert "Rust" in languages


@pytest.mark.asyncio
async def test_language_frequency_counts_projects(repo):
    item1 = make_item(repo_name="a/repo", repo_languages=["Python"])
    item2 = make_item(repo_name="b/repo", repo_languages=["Python", "Go"])

    await repo.persist_search_result(item=item1)
    await repo.persist_search_result(item=item2)

    result = await repo.get_language_frequency("langchain")

    freq = {r["language"]: r["project_count"] for r in result}
    assert freq["Python"] == 2
    assert freq["Go"] == 1


# --- top projects ---


@pytest.mark.asyncio
async def test_top_projects(repo):
    for i in range(3):
        item = make_item(
            repo_name="popular/repo",
            file_path=f"file{i}.py",
            sha=f"sha{i}",
        )
        await repo.persist_search_result(item=item)

    item = make_item(repo_name="other/repo", file_path="x.py", sha="xsha")
    await repo.persist_search_result(item=item)

    result = await repo.get_top_projects("langchain")

    assert result[0]["repo_name"] == "popular/repo"
    assert result[0]["mentions"] == 3
    assert result[1]["repo_name"] == "other/repo"
    assert result[1]["mentions"] == 1


@pytest.mark.asyncio
async def test_top_projects_limits_to_5(repo):
    for i in range(7):
        item = make_item(
            repo_name=f"repo{i}/project",
            repo_url=f"https://github.com/repo{i}/project",
            file_path="main.py",
            sha=f"sha{i}",
        )
        await repo.persist_search_result(item=item)

    result = await repo.get_top_projects("langchain")

    assert len(result) <= 5
