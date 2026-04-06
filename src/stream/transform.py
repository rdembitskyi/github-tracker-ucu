from typing import Callable

from src.stream.types import TrackedKeywordItem


def parse_search_item(item: dict, keyword: str) -> TrackedKeywordItem:
    return TrackedKeywordItem(
        keyword=keyword,
        repo_name=item["repository"]["full_name"],
        repo_url=item["repository"]["html_url"],
        repo_languages=[],
        file_path=item["path"],
        sha=item["sha"],
    )
