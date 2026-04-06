import pytest

from src.config import GITHUB_SEARCH_TOKENS_PER_MIN, SCHEDULER_JITTER
from src.rate_limiter.scheduler import KeywordScheduler


@pytest.fixture
def scheduler():
    s = KeywordScheduler()
    s.keywords.clear()
    return s


@pytest.mark.asyncio
async def test_add_keyword(scheduler):
    await scheduler.add("langchain")
    assert scheduler.has("langchain")


@pytest.mark.asyncio
async def test_add_duplicate_ignored(scheduler):
    await scheduler.add("langchain")
    await scheduler.add("langchain")
    assert list(scheduler.keywords) == ["langchain"]


@pytest.mark.asyncio
async def test_add_multiple(scheduler):
    await scheduler.add("a")
    await scheduler.add("b")
    await scheduler.add("c")
    assert list(scheduler.keywords) == ["a", "b", "c"]


@pytest.mark.asyncio
async def test_remove_keyword(scheduler):
    await scheduler.add("langchain")
    await scheduler.remove("langchain")
    assert not scheduler.has("langchain")


@pytest.mark.asyncio
async def test_remove_nonexistent_is_safe(scheduler):
    await scheduler.remove("nope")
    assert list(scheduler.keywords) == []


@pytest.mark.asyncio
async def test_next_returns_none_when_empty(scheduler):
    assert await scheduler.next() is None


@pytest.mark.asyncio
async def test_next_rotates(scheduler):
    await scheduler.add("a")
    await scheduler.add("b")
    await scheduler.add("c")

    assert await scheduler.next() == "a"
    assert await scheduler.next() == "b"
    assert await scheduler.next() == "c"
    assert await scheduler.next() == "a"


@pytest.mark.asyncio
async def test_next_single_keyword_repeats(scheduler):
    await scheduler.add("only")
    assert await scheduler.next() == "only"
    assert await scheduler.next() == "only"


@pytest.mark.asyncio
async def test_add_during_rotation_goes_to_end(scheduler):
    await scheduler.add("a")
    await scheduler.add("b")
    await scheduler.next()  # "a", rotates → ["b", "a"]
    await scheduler.add("c")  # appends → ["b", "a", "c"]

    assert await scheduler.next() == "b"
    assert await scheduler.next() == "a"
    assert await scheduler.next() == "c"


@pytest.mark.asyncio
async def test_remove_during_rotation(scheduler):
    await scheduler.add("a")
    await scheduler.add("b")
    await scheduler.add("c")
    await scheduler.next()  # "a", rotates → ["b", "c", "a"]
    await scheduler.remove("b")  # → ["c", "a"]

    assert await scheduler.next() == "c"
    assert await scheduler.next() == "a"
    assert await scheduler.next() == "c"


@pytest.mark.asyncio
async def test_has_returns_false_when_empty(scheduler):
    assert not scheduler.has("langchain")


@pytest.mark.asyncio
async def test_interval_calculation():
    s = KeywordScheduler()
    assert s.interval == 60.0 / GITHUB_SEARCH_TOKENS_PER_MIN + SCHEDULER_JITTER
