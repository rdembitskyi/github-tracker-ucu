# GitHub Keyword Tracker

Tracks keyword mentions across GitHub Code Search and streams results in real-time via SSE.

## Architecture

```
POST /keywords/langchain
        |
        v
  KeywordScheduler          (round-robin deque, rate-limited to 9 req/min)
        |
        v
  polling_loop               (async loop, pushes keyword into Subject)
        |
        v
  RxPY Pipeline              (Subject -> flat_map -> map -> filter -> flat_map -> flat_map)
   |                          
   |-- search_code            GitHub Code Search API
   |-- parse_search_item      api dict -> frozen TrackedKeywordItem
   |-- filter_already_tracked DB dedup via indexed dedup_key
   |-- enrich_with_languages  GitHub /repos/{owner}/{repo}/languages API
   |-- persist_and_pass       PostgreSQL via SQLAlchemy async + marks is_new_project
        |
        v
  dispatch_to_subscribers    (pushes to per-keyword asyncio.Queue)
        |
        v
  SSE StreamingResponse      (GET /subscribe/{keyword})
```

**Storage**: PostgreSQL with 3 tables — `repos`, `repo_languages`, `tracked_keyword_items`. Dedup enforced at DB level via unique indexed `dedup_key` (hash of repo_name + file_path + sha).

**Rate limiting**: Single `KeywordScheduler` manages all keywords in a round-robin deque. 9 tokens/min = 1 request every ~7 seconds, shared across all keywords.

**FP approach**: Immutable frozen dataclasses, RxPY reactive pipeline with composable operators, pure transform functions, side effects pushed to pipeline edges.

## Setup

```bash
# Start PostgreSQL
docker-compose up -d

# Install dependencies
pip install -r requirements.txt

# Configure .env
echo "GITHUB_TOKEN=ghp_your_token_here" > .env
echo "DATABASE_URL=postgresql://postgres:postgres@localhost:5432/mydb" >> .env

# Run
uvicorn src.api_server.app:app --reload
```

## API

### Health check
```bash
curl http://localhost:8000/health
```

### Start tracking a keyword
```bash
curl -X POST http://localhost:8000/keywords/langchain
```

### Stop tracking a keyword
```bash
curl -X DELETE http://localhost:8000/keywords/langchain
```

### Subscribe to live stream (SSE)
```bash
curl -N http://localhost:8000/subscribe/langchain
```

### Top 5 projects by mentions (last 24h)
```bash
curl http://localhost:8000/analytics/langchain/top-projects
```

### Language frequency
```bash
curl http://localhost:8000/analytics/langchain/languages
```