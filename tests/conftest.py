import pytest
import pytest_asyncio
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker

from src.config import get_database_url
from src.storage.schema import Base
from src.storage.repository import GitHubTrackerRepository
from src.stream.types import TrackedKeywordItem

TEST_SCHEMA = "test_gh_tracker"


def make_item(**overrides) -> TrackedKeywordItem:
    defaults = {
        "keyword": "langchain",
        "repo_name": "owner/repo",
        "repo_url": "https://github.com/owner/repo",
        "repo_languages": ["Python"],
        "file_path": "src/main.py",
        "sha": "abc123",
    }
    return TrackedKeywordItem(**{**defaults, **overrides})


@pytest_asyncio.fixture
async def repo():
    url = get_database_url().replace("postgresql://", "postgresql+asyncpg://")
    engine = create_async_engine(url)

    async with engine.begin() as conn:
        await conn.execute(text(f"DROP SCHEMA IF EXISTS {TEST_SCHEMA} CASCADE"))
        await conn.execute(text(f"CREATE SCHEMA {TEST_SCHEMA}"))

    schema_engine = create_async_engine(
        url,
        execution_options={"schema_translate_map": {None: TEST_SCHEMA}},
    )

    async with schema_engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    r = GitHubTrackerRepository()
    r.engine = schema_engine
    r.session_factory = async_sessionmaker(schema_engine, expire_on_commit=False)

    yield r

    async with engine.begin() as conn:
        await conn.execute(text(f"DROP SCHEMA IF EXISTS {TEST_SCHEMA} CASCADE"))

    await schema_engine.dispose()
    await engine.dispose()
