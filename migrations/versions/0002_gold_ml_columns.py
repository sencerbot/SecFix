"""Gold ML scoring columns.

Revision ID: 0002_gold_ml_columns
Revises: 0001_initial
Create Date: 2026-12-26
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0002_gold_ml_columns"
down_revision = "0001_initial"
branch_labels = None
depends_on = None

COLUMNS = [
    ("ml_score", sa.Integer()),
    ("ml_probability", sa.Float()),
    ("ml_action", sa.String(64)),
    ("ml_method", sa.String(256)),
    ("ml_model_version", sa.String(128)),
    ("ml_top_features_json", sa.JSON()),
    ("ml_explanation", sa.Text()),
]


def _schema() -> str | None:
    return "gold" if op.get_bind().dialect.name == "postgresql" else None


def upgrade() -> None:
    schema = _schema()
    existing = {
        col["name"]
        for col in sa.inspect(op.get_bind()).get_columns("gold_companies", schema=schema)
    }
    for name, type_ in COLUMNS:
        if name not in existing:
            op.add_column("gold_companies", sa.Column(name, type_, nullable=True), schema=schema)


def downgrade() -> None:
    schema = _schema()
    for name, _ in COLUMNS:
        op.drop_column("gold_companies", name, schema=schema)
