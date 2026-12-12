"""Database engine, session factory, and atomic transaction context manager."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from config.settings import Settings, get_settings
from database.models import Base


def build_engine(dsn: str | None = None, settings: Settings | None = None) -> Engine:
    """Create a configured SQLAlchemy Engine with pooling and UTC timezone enforcement."""
    cfg = settings or get_settings()
    target_dsn = dsn or cfg.active_oltp_dsn

    if target_dsn.startswith("sqlite"):
        engine = create_engine(
            target_dsn,
            future=True,
            connect_args={"check_same_thread": False},
        )

        @event.listens_for(engine, "connect")
        def _sqlite_pragma(dbapi_conn, _connection_record):
            cursor = dbapi_conn.cursor()
            cursor.execute("PRAGMA foreign_keys=ON;")
            cursor.execute("PRAGMA journal_mode=WAL;")
            cursor.execute("PRAGMA synchronous=NORMAL;")
            cursor.close()

        return engine

    engine = create_engine(
        target_dsn,
        future=True,
        pool_size=15,
        max_overflow=25,
        pool_pre_ping=True,
        pool_recycle=1800,
    )

    @event.listens_for(engine, "connect")
    def _pg_timezone(dbapi_conn, _connection_record):
        cursor = dbapi_conn.cursor()
        cursor.execute("SET TIME ZONE 'UTC';")
        cursor.close()

    return engine


def init_schema(engine: Engine) -> None:
    """Create all ORM tables if they do not exist."""
    Base.metadata.create_all(bind=engine)


def check_connection(engine: Engine) -> bool:
    """Verify database connectivity with a lightweight SELECT 1 probe."""
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True
    except Exception:
        return False


def make_session_factory(engine: Engine) -> sessionmaker[Session]:
    """Return a configured SQLAlchemy sessionmaker."""
    return sessionmaker(bind=engine, autoflush=False, autocommit=False, expire_on_commit=False)


@contextmanager
def atomic_session(session_factory: sessionmaker[Session]) -> Generator[Session, None, None]:
    """Provide an atomic transactional session scope with automatic rollback on failure."""
    session = session_factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
