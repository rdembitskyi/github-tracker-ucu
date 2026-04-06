import os

from dotenv import load_dotenv

load_dotenv()


def get_github_token():
    return os.environ["GITHUB_TOKEN"]


def get_database_url():
    return os.environ.get(
        "DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/mydb"
    )


GITHUB_SEARCH_TOKENS_PER_MIN = 9
SCHEDULER_JITTER = 0.12
