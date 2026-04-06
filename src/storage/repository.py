from datetime import datetime, timedelta, UTC

from sqlalchemy import select, func
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker

from src.config import get_database_url
from src.storage.schema import Base, Repo, RepoLanguage, TrackedKeywordDBItem
from src.stream.types import TrackedKeywordItem
from src.utils import singleton


@singleton
class GitHubTrackerRepository:
    def __init__(self):
        self.engine = None
        self.session_factory = None

    async def initialize(self):
        url = get_database_url().replace("postgresql://", "postgresql+asyncpg://")
        self.engine = create_async_engine(url, pool_size=15, max_overflow=45)
        self.session_factory = async_sessionmaker(self.engine, expire_on_commit=False)

        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)

    async def get_or_create_repo(
        self, session, name: str, url: str
    ) -> tuple[int, bool]:
        stmt = (
            insert(Repo)
            .values(name=name, url=url)
            .on_conflict_do_nothing(index_elements=["name"])
            .returning(Repo.id)
        )
        result = (await session.execute(stmt)).scalar_one_or_none()

        if result:
            return result, True

        repo_id = (
            await session.execute(select(Repo.id).where(Repo.name == name))
        ).scalar_one_or_none()
        return repo_id, False

    async def save_repo_languages(self, session, repo_id: int, languages: list[str]):
        if not languages:
            return
        stmt = (
            insert(RepoLanguage)
            .values([{"repo_id": repo_id, "language": lang} for lang in languages])
            .on_conflict_do_nothing(index_elements=["repo_id", "language"])
        )
        await session.execute(stmt)

    async def is_already_tracked(self, dedup_key: int) -> bool:
        async with self.session_factory() as session:
            result = await session.execute(
                select(TrackedKeywordDBItem.dedup_key).where(
                    TrackedKeywordDBItem.dedup_key == dedup_key
                )
            )
            return result.scalar_one_or_none() is not None

    async def save_keyword_item(self, session, repo_id: int, item: TrackedKeywordItem):
        stmt = (
            insert(TrackedKeywordDBItem)
            .values(
                dedup_key=item.dedup_key,
                repo_id=repo_id,
                keyword=item.keyword,
                file_path=item.file_path,
                sha=item.sha,
            )
            .on_conflict_do_nothing()
        )
        await session.execute(stmt)

    async def persist_search_result(self, item: TrackedKeywordItem) -> bool:
        async with self.session_factory() as session:
            repo_id, is_new_project = await self.get_or_create_repo(
                session, name=item.repo_name, url=item.repo_url
            )
            await self.save_repo_languages(
                session, repo_id=repo_id, languages=item.repo_languages
            )
            await self.save_keyword_item(session, repo_id=repo_id, item=item)
            await session.commit()
            return is_new_project

    async def get_top_projects(self, keyword: str, limit: int = 5) -> list[dict]:
        since = datetime.utcnow() - timedelta(days=1)
        async with self.session_factory() as session:
            result = await session.execute(
                select(
                    Repo.name,
                    Repo.url,
                    func.count(TrackedKeywordDBItem.id).label("mentions"),
                )
                .join(Repo, Repo.id == TrackedKeywordDBItem.repo_id)
                .where(
                    TrackedKeywordDBItem.keyword == keyword,
                    TrackedKeywordDBItem.created_at > since,
                )
                .group_by(Repo.name, Repo.url)
                .order_by(func.count(TrackedKeywordDBItem.id).desc())
                .limit(limit)
            )
            return [
                {"repo_name": name, "repo_url": url, "mentions": mentions}
                for name, url, mentions in result.all()
            ]

    async def get_language_frequency(self, keyword: str) -> list[dict]:
        async with self.session_factory() as session:
            result = await session.execute(
                select(
                    RepoLanguage.language,
                    func.count(func.distinct(Repo.id)).label("project_count"),
                )
                .join(Repo, Repo.id == RepoLanguage.repo_id)
                .join(TrackedKeywordDBItem, TrackedKeywordDBItem.repo_id == Repo.id)
                .where(TrackedKeywordDBItem.keyword == keyword)
                .group_by(RepoLanguage.language)
                .order_by(func.count(func.distinct(Repo.id)).desc())
            )
            return [
                {"language": language, "project_count": count}
                for language, count in result.all()
            ]
