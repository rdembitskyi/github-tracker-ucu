import asyncio
from collections import deque

from src.config import GITHUB_SEARCH_TOKENS_PER_MIN, SCHEDULER_JITTER
from src.utils import singleton


@singleton
class KeywordScheduler:
    def __init__(self, tokens_per_min: int = GITHUB_SEARCH_TOKENS_PER_MIN):
        self.keywords = deque()
        self.interval = 60.0 / tokens_per_min + SCHEDULER_JITTER
        self.lock = asyncio.Lock()

    async def add(self, keyword: str):
        async with self.lock:
            if keyword not in self.keywords:
                self.keywords.append(keyword)

    async def remove(self, keyword: str):
        async with self.lock:
            if keyword in self.keywords:
                self.keywords.remove(keyword)

    async def next(self) -> str | None:
        async with self.lock:
            if not self.keywords:
                return None
            keyword = self.keywords[0]
            self.keywords.rotate(-1)
            return keyword

    def has(self, keyword: str) -> bool:
        return keyword in self.keywords

    async def wait(self):
        await asyncio.sleep(self.interval)
