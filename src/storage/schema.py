from datetime import datetime

from sqlalchemy import String, BigInteger, ForeignKey, UniqueConstraint, DateTime, func
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


class Repo(Base):
    __tablename__ = "repos"

    id: Mapped[int] = mapped_column(primary_key=True)
    name: Mapped[str] = mapped_column(
        String(255), unique=True, nullable=False, index=True
    )
    url: Mapped[str] = mapped_column(String(512), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())

    languages: Mapped[list["RepoLanguage"]] = relationship(back_populates="repo")
    tracked_items: Mapped[list["TrackedKeywordDBItem"]] = relationship(
        back_populates="repo"
    )


class RepoLanguage(Base):
    __tablename__ = "repo_languages"
    __table_args__ = (UniqueConstraint("repo_id", "language"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    repo_id: Mapped[int] = mapped_column(ForeignKey("repos.id"), nullable=False)
    language: Mapped[str] = mapped_column(String(100), nullable=False)

    repo: Mapped["Repo"] = relationship(back_populates="languages")


class TrackedKeywordDBItem(Base):
    __tablename__ = "tracked_keyword_items"
    __table_args__ = (UniqueConstraint("repo_id", "keyword", "file_path", "sha"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    dedup_key: Mapped[int] = mapped_column(
        BigInteger, unique=True, nullable=False, index=True
    )
    repo_id: Mapped[int] = mapped_column(ForeignKey("repos.id"), nullable=False)
    keyword: Mapped[str] = mapped_column(String(255), nullable=False)
    file_path: Mapped[str] = mapped_column(String(512), nullable=False)
    sha: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime, server_default=func.now())

    repo: Mapped["Repo"] = relationship(back_populates="tracked_items")
