import asyncio
import logging
import sys

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse

from src.rate_limiter.scheduler import KeywordScheduler
from src.storage.repository import GitHubTrackerRepository
from src.stream.pipeline import create_pipeline, polling_loop

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - [%(filename)s:%(lineno)d] - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

logger = logging.getLogger(__name__)
logging.getLogger("httpx").setLevel(logging.WARNING)


def create_event_bus():
    subscribers: dict[str, list[asyncio.Queue]] = {}

    def publish(item):
        logger.info(
            f"Publishing item for '{item.keyword}', active subscribers: {list(subscribers.keys())}"
        )
        for queue in subscribers.get(item.keyword, []):
            queue.put_nowait(item)

    def subscribe(keyword: str) -> asyncio.Queue:
        queue = asyncio.Queue()
        subscribers.setdefault(keyword, []).append(queue)
        return queue

    def unsubscribe(keyword: str, queue: asyncio.Queue):
        if keyword in subscribers:
            subscribers[keyword].remove(queue)

    return publish, subscribe, unsubscribe


publish, subscribe_queue, unsubscribe_queue = create_event_bus()


@asynccontextmanager
async def lifespan(application):
    repo = GitHubTrackerRepository()
    await repo.initialize()

    scheduler = KeywordScheduler()

    pipeline, trigger = create_pipeline(repo=repo)
    pipeline.subscribe(
        on_next=publish,
        on_error=lambda e: logger.error(f"Pipeline error: {e}", exc_info=True),
    )

    asyncio.create_task(polling_loop(scheduler=scheduler, trigger=trigger))
    yield


app = FastAPI(title="GitHub Keyword Tracker API", lifespan=lifespan)


@app.get("/health")
async def health_check():
    return {"status": "ok"}


@app.post("/keywords/{keyword}")
async def add_keyword(keyword: str):
    scheduler = KeywordScheduler()
    await scheduler.add(keyword)
    return {"status": "tracking", "keyword": keyword}


@app.delete("/keywords/{keyword}")
async def remove_keyword(keyword: str):
    scheduler = KeywordScheduler()
    await scheduler.remove(keyword)
    return {"status": "removed", "keyword": keyword}


async def observable_to_sse(keyword: str):
    queue = subscribe_queue(keyword)
    try:
        while True:
            item = await queue.get()
            yield f"data: {item.to_view()}\n\n"
    finally:
        unsubscribe_queue(keyword, queue)


@app.get("/subscribe/{keyword}")
async def subscribe_to_keyword(keyword: str):
    scheduler = KeywordScheduler()
    if not scheduler.has(keyword):
        raise HTTPException(
            status_code=404, detail=f"Keyword '{keyword}' is not being tracked"
        )
    return StreamingResponse(
        observable_to_sse(keyword),
        media_type="text/event-stream",
    )


@app.get("/analytics/{keyword}/top-projects")
async def top_projects(keyword: str):
    repo = GitHubTrackerRepository()
    return await repo.get_top_projects(keyword)


@app.get("/analytics/{keyword}/languages")
async def language_frequency(keyword: str):
    repo = GitHubTrackerRepository()
    return await repo.get_language_frequency(keyword)
