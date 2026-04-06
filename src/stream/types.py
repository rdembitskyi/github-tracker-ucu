import json
from dataclasses import dataclass, asdict, replace
from datetime import datetime, UTC


@dataclass(frozen=True)
class TrackedKeywordItem:
    keyword: str
    repo_name: str
    repo_url: str
    repo_languages: list[str]
    file_path: str
    sha: str
    is_new_project: bool = False

    @property
    def dedup_key(self) -> int:
        return hash((self.repo_name, self.file_path, self.sha))

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(asdict(self))

    def to_view(self) -> str:
        return json.dumps({
            "repo_name": self.repo_name,
            "repo_url": self.repo_url,
            "languages": self.repo_languages,
            "is_new_project": self.is_new_project,
            "ts": datetime.now(UTC).strftime("%Y-%m-%d %H:%M:%S"),
        })

    def with_new_project(self, is_new: bool) -> "TrackedKeywordItem":
        return replace(self, is_new_project=is_new)
