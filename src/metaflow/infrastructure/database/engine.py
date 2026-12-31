"""Engine/session creation for PostgreSQL (production shape) and SQLite (local)."""

from __future__ import annotations

import os
from pathlib import Path

from sqlalchemy import Engine, create_engine, inspect, text
from sqlalchemy.orm import Session, sessionmaker

from metaflow.infrastructure.database.models import Base

SCHEMAS = ["metadata", "control", "monitoring", "bronze", "silver", "gold"]
DEFAULT_DATABASE_URL = "sqlite:///data/metaflow.db"


def database_url_from_env(explicit: str | None = None) -> str:
    return explicit or os.getenv("DATABASE_URL") or DEFAULT_DATABASE_URL


def create_db_engine(database_url: str | None = None) -> Engine:
    url = database_url_from_env(database_url)
    if url.startswith("sqlite:///"):
        path = Path(url.removeprefix("sqlite:///"))
        if str(path) != ":memory:":
            path.parent.mkdir(parents=True, exist_ok=True)
        engine = create_engine(url, future=True)
        # SQLite has no schemas: strip them so identical models work locally.
        return engine.execution_options(
            schema_translate_map={schema: None for schema in SCHEMAS}
        )
    return create_engine(url, future=True, pool_pre_ping=True)


def init_db(engine: Engine) -> None:
    """Create schemas (PostgreSQL) and all tables. Safe to run repeatedly."""
    if engine.dialect.name == "postgresql":
        with engine.begin() as conn:
            for schema in SCHEMAS:
                conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{schema}"'))
    Base.metadata.create_all(engine)
    _ensure_gold_ml_columns(engine)


def _ensure_gold_ml_columns(engine: Engine) -> None:
    """Add ML columns to pre-v2 databases (create_all never alters tables)."""
    columns = {
        "ml_score": "INTEGER",
        "ml_probability": "FLOAT",
        "ml_action": "VARCHAR(64)",
        "ml_method": "VARCHAR(256)",
        "ml_model_version": "VARCHAR(128)",
        "ml_top_features_json": "JSON",
        "ml_explanation": "TEXT",
    }
    schema = "gold" if engine.dialect.name == "postgresql" else None
    existing = {
        col["name"] for col in inspect(engine).get_columns("gold_companies", schema=schema)
    }
    missing = {name: ddl for name, ddl in columns.items() if name not in existing}
    if not missing:
        return
    table = "gold.gold_companies" if schema else "gold_companies"
    with engine.begin() as conn:
        for name, ddl in missing.items():
            conn.execute(text(f"ALTER TABLE {table} ADD COLUMN {name} {ddl}"))


def session_factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)
