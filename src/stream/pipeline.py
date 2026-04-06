import asyncio
import logging
from dataclasses import replace

import reactivex as rx
from reactivex import operators as ops
from reactivex.subject import Subject

from src.git_client.client import search_code, fetch_repo_languages
from src.storage.repository import GitHubTrackerRepository
from src.rate_limiter.scheduler import KeywordScheduler
from src.stream.transform import parse_search_item
from src.stream.types import TrackedKeywordItem

logger = logging.getLogger(__name__)


def as_observable(coro):
    return lambda item: rx.from_future(asyncio.ensure_future(coro(item)))


async def polling_loop(scheduler: KeywordScheduler, trigger: Subject):
    while True:
        await scheduler.wait()
        keyword = await scheduler.next()
        if keyword:
            logger.info(f"Polling keyword: '{keyword}'")
            trigger.on_next(keyword)


async def filter_already_tracked(
    repo, item: TrackedKeywordItem
) -> TrackedKeywordItem | None:
    if await repo.is_already_tracked(item.dedup_key):
        return None
    return item


async def persist_and_pass(repo, item: TrackedKeywordItem) -> TrackedKeywordItem:
    is_new = await repo.persist_search_result(item=item)
    return item.with_new_project(is_new) if is_new else item


async def enrich_with_languages(item: TrackedKeywordItem) -> TrackedKeywordItem:
    languages = await fetch_repo_languages(item.repo_name)
    return replace(item, repo_languages=languages)


def create_pipeline(repo: GitHubTrackerRepository):
    trigger = Subject()

    pipeline = trigger.pipe(
        ops.flat_map(
            lambda keyword: rx.from_future(
                asyncio.ensure_future(search_code(query=keyword))
            ).pipe(
                ops.flat_map(lambda resp: rx.from_iterable(resp.get("items", []))),
                ops.map(lambda item: parse_search_item(item=item, keyword=keyword)),
                ops.flat_map(
                    as_observable(lambda item: filter_already_tracked(repo, item))
                ),
                ops.filter(lambda item: item is not None),
                ops.flat_map(as_observable(enrich_with_languages)),
                ops.flat_map(as_observable(lambda item: persist_and_pass(repo, item))),
                ops.catch(lambda err, src: log_and_continue(err)),
            )
        ),
    )

    return pipeline, trigger


def log_and_continue(err):
    logger.error(f"Pipeline error: {err}", exc_info=True)
    return rx.empty()
